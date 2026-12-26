package main

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/xdg-go/scram"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// fake is an in-process MongoDB server with one collection, for as much of
// the protocol as the rill uses. The driver has none of its own.
type fake struct {
	t    *testing.T
	addr string

	mu         sync.Mutex
	docs       []bson.Raw
	commands   []bson.Raw            // all but the driver's own
	conns      int                   // accepted
	fail       map[string]bson.D     // the answer to a command, by its name
	writeError func(bson.Raw) bson.D // what is wrong with an inserted document, if anything
	hang       chan struct{}         // when set, find waits for it to close
	replicaSet string
	hello      func() bson.D // instead of the usual answer
	user, pass string        // when set, a login is needed
	certUser   bool          // a login by certificate is needed
	logins     []string
}

func newFake(t *testing.T) *fake { return newFakeTLS(t, nil) }

func newFakeTLS(t *testing.T, conf *tls.Config) *fake {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	f := &fake{t: t, addr: l.Addr().String(), fail: map[string]bson.D{}}
	if conf != nil {
		l = tls.NewListener(l, conf)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns++
			f.mu.Unlock()
			go f.serve(c)
		}
	}()
	return f
}

func (f *fake) add(docs ...bson.D) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, d := range docs {
		b, err := bson.Marshal(d)
		must(f.t, err)
		f.docs = append(f.docs, b)
	}
}

// all is the collection as Extended JSON, a line each.
func (f *fake) all() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var b strings.Builder
	for _, d := range f.docs {
		j, err := bson.MarshalExtJSON(d, false, false)
		must(f.t, err)
		b.Write(append(j, '\n'))
	}
	return b.String()
}

// sent is the commands of a name.
func (f *fake) sent(name string) []bson.Raw {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []bson.Raw
	for _, c := range f.commands {
		if es, _ := c.Elements(); es[0].Key() == name {
			out = append(out, c)
		}
	}
	return out
}

func (f *fake) connections() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conns
}

const (
	opReply = 1
	opQuery = 2004
	opMsg   = 2013
)

func (f *fake) serve(c net.Conn) {
	defer c.Close()
	s := &session{f: f}
	for {
		head := make([]byte, 16)
		if _, err := io.ReadFull(c, head); err != nil {
			return
		}
		body := make([]byte, binary.LittleEndian.Uint32(head)-16)
		if _, err := io.ReadFull(c, body); err != nil {
			return
		}
		var reply []byte
		code := uint32(opMsg)
		switch binary.LittleEndian.Uint32(head[12:]) {
		case opQuery:
			at := 4 + bytes.IndexByte(body[4:], 0) + 1 + 8
			answer, _ := bson.Marshal(s.answer(bson.Raw(body[at:]), nil))
			code = opReply
			reply = binary.LittleEndian.AppendUint32(make([]byte, 16), 1)
			reply = append(reply, answer...)
		case opMsg:
			cmd, lists := sections(body[4:])
			answer, err := bson.Marshal(s.answer(cmd, lists))
			if err != nil {
				f.t.Error(err)
				return
			}
			reply = append(make([]byte, 5), answer...)
		default:
			return
		}
		out := binary.LittleEndian.AppendUint32(nil, uint32(16+len(reply)))
		out = binary.LittleEndian.AppendUint32(out, 1)
		out = append(out, head[4:8]...)
		out = binary.LittleEndian.AppendUint32(out, code)
		if _, err := c.Write(append(out, reply...)); err != nil {
			return
		}
	}
}

// sections is the command of a message and its lists of documents.
func sections(b []byte) (cmd bson.Raw, lists map[string][]bson.Raw) {
	lists = map[string][]bson.Raw{}
	for len(b) > 4 {
		kind := b[0]
		n := binary.LittleEndian.Uint32(b[1:])
		part := b[1 : 1+n]
		b = b[1+n:]
		if kind == 0 {
			cmd = bson.Raw(part)
			continue
		}
		name, docs, _ := bytes.Cut(part[4:], []byte{0})
		for len(docs) > 0 {
			n := binary.LittleEndian.Uint32(docs)
			lists[string(name)] = append(lists[string(name)], bson.Raw(docs[:n]))
			docs = docs[n:]
		}
	}
	return cmd, lists
}

// session is one connection.
type session struct {
	f     *fake
	in    bool // logged in
	conv  *scram.ServerConversation
	batch []bson.Raw // what getMore still has to give
}

var ok1 = bson.E{Key: "ok", Value: 1.0}

func failure(code int32, name, text string) bson.D {
	return bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: text}, {Key: "code", Value: code}, {Key: "codeName", Value: name}}
}

func (s *session) answer(cmd bson.Raw, lists map[string][]bson.Raw) bson.D {
	f := s.f
	es, err := cmd.Elements()
	if err != nil {
		f.t.Error(err)
		return bson.D{}
	}
	name := es[0].Key()
	switch name {
	case "hello", "isMaster", "ismaster":
		if f.hello != nil {
			return f.hello()
		}
		d := bson.D{{Key: "ismaster", Value: true}, {Key: "isWritablePrimary", Value: true}, {Key: "helloOk", Value: true},
			{Key: "maxBsonObjectSize", Value: int32(16 << 20)}, {Key: "maxMessageSizeBytes", Value: int32(48000000)},
			{Key: "maxWriteBatchSize", Value: int32(100000)}, {Key: "minWireVersion", Value: int32(0)},
			{Key: "maxWireVersion", Value: int32(21)}, {Key: "logicalSessionTimeoutMinutes", Value: int32(30)}, ok1}
		if f.replicaSet != "" {
			d = append(d, bson.E{Key: "setName", Value: f.replicaSet}, bson.E{Key: "me", Value: f.addr},
				bson.E{Key: "hosts", Value: bson.A{f.addr}}, bson.E{Key: "primary", Value: f.addr})
		}
		if _, err := cmd.LookupErr("saslSupportedMechs"); err == nil {
			d = append(d, bson.E{Key: "saslSupportedMechs", Value: bson.A{"SCRAM-SHA-256"}})
		}
		return d
	case "endSessions", "killCursors", "ping":
		if name == "ping" && s.needsLogin() {
			return failure(13, "Unauthorized", "Command ping requires authentication")
		}
		return bson.D{ok1}
	case "saslStart", "saslContinue":
		return s.login(cmd)
	case "authenticate":
		f.mu.Lock()
		defer f.mu.Unlock()
		f.logins = append(f.logins, cmd.Lookup("mechanism").StringValue()+" "+cmd.Lookup("$db").StringValue())
		s.in = true
		return bson.D{ok1}
	}
	if s.needsLogin() {
		return failure(13, "Unauthorized", "Command "+name+" requires authentication")
	}
	f.mu.Lock()
	f.commands = append(f.commands, slices.Clone(cmd))
	answer, hang := f.fail[name], f.hang
	f.mu.Unlock()
	if hang != nil {
		<-hang
	}
	if answer != nil {
		return answer
	}
	return s.command(name, cmd, lists)
}

func (s *session) needsLogin() bool { return (s.f.user != "" || s.f.certUser) && !s.in }

func (s *session) login(cmd bson.Raw) bson.D {
	f := s.f
	_, payload := cmd.Lookup("payload").Binary()
	if s.conv == nil {
		server, err := scram.SHA256.NewServer(func(user string) (scram.StoredCredentials, error) {
			if user != f.user {
				return scram.StoredCredentials{}, errors.New("no such user")
			}
			cl, err := scram.SHA256.NewClient(f.user, f.pass, "")
			if err != nil {
				return scram.StoredCredentials{}, err
			}
			return cl.GetStoredCredentials(scram.KeyFactors{Salt: "0123456789abcdef", Iters: 4096}), nil
		})
		if err != nil {
			f.t.Error(err)
		}
		s.conv = server.NewConversation()
		f.mu.Lock()
		f.logins = append(f.logins, cmd.Lookup("mechanism").StringValue()+" "+cmd.Lookup("$db").StringValue())
		f.mu.Unlock()
	}
	answer := ""
	if !s.conv.Done() {
		var err error
		if answer, err = s.conv.Step(string(payload)); err != nil {
			return failure(18, "AuthenticationFailed", "Authentication failed.")
		}
	}
	s.in = s.conv.Valid()
	return bson.D{{Key: "conversationId", Value: int32(1)}, {Key: "done", Value: s.conv.Done()},
		{Key: "payload", Value: bson.Binary{Data: []byte(answer)}}, ok1}
}

func lookup(doc bson.Raw, path string) (bson.RawValue, bool) {
	v, err := doc.LookupErr(strings.Split(path, ".")...)
	return v, err == nil
}

// matches knows $eq only: any other condition is met, as a careless filter's
// would be.
func matches(doc, filter bson.Raw) bool {
	es, _ := filter.Elements()
	for _, e := range es {
		want := e.Value()
		if cond, ok := want.DocumentOK(); ok {
			if want, ok = lookup(cond, "$eq"); !ok {
				continue
			}
		}
		if got, ok := lookup(doc, e.Key()); !ok || !got.Equal(want) {
			return false
		}
	}
	return true
}

func (s *session) command(name string, cmd bson.Raw, lists map[string][]bson.Raw) bson.D {
	f := s.f
	f.mu.Lock()
	defer f.mu.Unlock()
	var bad bson.A
	n, modified := int32(0), int32(0)
	switch name {
	case "find", "aggregate":
		var found []bson.Raw
		limit := -1
		if v, ok := lookup(cmd, "limit"); ok {
			limit = int(v.AsInt64())
		}
		for _, d := range f.docs {
			if filter, ok := lookup(cmd, "filter"); (!ok || matches(d, filter.Document())) && len(found) != limit {
				found = append(found, d)
			}
		}
		first := min(2, len(found)) // the rest comes with getMore
		s.batch = found[first:]
		return cursor("firstBatch", found[:first], len(s.batch) > 0)
	case "getMore":
		rest := s.batch
		s.batch = nil
		return cursor("nextBatch", rest, false)
	case "insert":
		for i, d := range lists["documents"] {
			id := d.Lookup("_id")
			switch {
			case slices.ContainsFunc(f.docs, func(o bson.Raw) bool { return o.Lookup("_id").Equal(id) }):
				bad = append(bad, bson.D{{Key: "index", Value: int32(i)}, {Key: "code", Value: int32(11000)},
					{Key: "errmsg", Value: `E11000 duplicate key error collection: shop.orders index: _id_ dup key: { _id: "` + payload + `" }`}})
			case f.writeError != nil && f.writeError(d) != nil:
				bad = append(bad, append(bson.D{{Key: "index", Value: int32(i)}}, f.writeError(d)...))
			default:
				f.docs = append(f.docs, slices.Clone(d))
				n++
			}
		}
	case "update":
		var upserted bson.A
		for i, u := range lists["updates"] {
			filter, change := u.Lookup("q").Document(), u.Lookup("u").Document()
			set, merge := lookup(change, "$set")
			at := slices.IndexFunc(f.docs, func(d bson.Raw) bool { return matches(d, filter) })
			var old bson.D
			if at >= 0 {
				must(f.t, bson.Unmarshal(f.docs[at], &old))
			}
			next := bson.D{}
			if merge {
				next = slices.Clone(old)
				var fields bson.D
				must(f.t, bson.Unmarshal(set.Document(), &fields))
				for _, e := range fields {
					if j := slices.IndexFunc(next, func(o bson.E) bool { return o.Key == e.Key }); j >= 0 {
						next[j] = e
					} else {
						next = append(next, e)
					}
				}
			} else {
				must(f.t, bson.Unmarshal(change, &next))
				if at >= 0 && next[0].Key != "_id" {
					next = append(bson.D{old[0]}, next...)
				}
			}
			if at < 0 && next[0].Key != "_id" {
				next = append(bson.D{{Key: "_id", Value: bson.NewObjectID()}}, next...)
			}
			b, err := bson.Marshal(next)
			must(f.t, err)
			n++
			switch {
			case at < 0:
				f.docs = append(f.docs, b)
				upserted = append(upserted, bson.D{{Key: "index", Value: int32(i)}, {Key: "_id", Value: next[0].Value}})
			case !bytes.Equal(f.docs[at], b):
				f.docs[at] = b
				modified++
			}
		}
		d := bson.D{{Key: "n", Value: n}, {Key: "nModified", Value: modified}, ok1}
		if upserted != nil {
			d = append(d, bson.E{Key: "upserted", Value: upserted})
		}
		return d
	case "delete":
		for _, del := range lists["deletes"] {
			if at := slices.IndexFunc(f.docs, func(d bson.Raw) bool { return matches(d, del.Lookup("q").Document()) }); at >= 0 {
				f.docs = slices.Delete(f.docs, at, at+1)
				n++
			}
		}
	default:
		return failure(59, "CommandNotFound", "no such command: '"+name+"'")
	}
	d := bson.D{{Key: "n", Value: n}, ok1}
	if bad != nil {
		d = append(d, bson.E{Key: "writeErrors", Value: bad})
	}
	return d
}

func cursor(field string, docs []bson.Raw, more bool) bson.D {
	id := int64(0)
	if more {
		id = 7
	}
	if docs == nil {
		docs = []bson.Raw{}
	}
	return bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: id}, {Key: "ns", Value: "shop.orders"}, {Key: field, Value: docs}}}, ok1}
}
