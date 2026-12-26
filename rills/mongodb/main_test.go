package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const payload = "S3NT1NEL" // in documents and rows that must not be logged

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type result struct {
	code     int
	out, err string
}

func doWith(t *testing.T, cfg, creds, in string) result {
	t.Helper()
	var out, errb rilltest.Buffer
	code := run(context.Background(), options{configPath: rilltest.Config(t, cfg), credentialsDir: creds}, strings.NewReader(in), &out, &errb)
	r := result{code, out.String(), errb.String()}
	if strings.Contains(r.err, payload) {
		t.Errorf("the log has the payload: %s", r.err)
	}
	return r
}

func do(t *testing.T, cfg, in string) result { t.Helper(); return doWith(t, cfg, "", in) }

func (r result) fails(t *testing.T, texts ...string) {
	t.Helper()
	if r.code != 1 {
		t.Errorf("exit %d, want 1; log %s", r.code, r.err)
	}
	for _, s := range texts {
		if !strings.Contains(r.err, s) {
			t.Errorf("the log does not say %q: %s", s, r.err)
		}
	}
}

func (r result) wants(t *testing.T, out string, texts ...string) {
	t.Helper()
	if r.code != 0 || r.out != out {
		t.Errorf("exit %d, log %s\n%swant\n%s", r.code, r.err, r.out, out)
	}
	for _, s := range texts {
		if !strings.Contains(r.err, s) {
			t.Errorf("the log does not say %q: %s", s, r.err)
		}
	}
}

// config is a config for the server: fields after the mode and the place.
func (f *fake) config(mode, more string) string {
	return fmt.Sprintf(`{"mode":%q,"hosts":[%q],"database":"shop","collection":"orders","connectTimeoutMs":5000%s}`, mode, f.addr, more)
}

// creds is a credentials directory with the credential "box".
func creds(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	must(t, os.Mkdir(filepath.Join(dir, "box"), 0o700))
	for k, v := range files {
		must(t, os.WriteFile(filepath.Join(dir, "box", k), []byte(v), 0o600))
	}
	return dir
}

func numbered(n int) (docs []bson.D) {
	for i := range n {
		docs = append(docs, bson.D{{Key: "_id", Value: i}, {Key: "even", Value: i%2 == 0}})
	}
	return docs
}

func TestFind(t *testing.T) {
	f := newFake(t)
	f.add(numbered(7)...)
	do(t, f.config("find", ""), "ignored\n").wants(t, f.all(), "read 7 documents from shop.orders")
	do(t, f.config("find", `,"filter":{"_id":{"$eq":3}}`), "").wants(t, "{\"_id\":3,\"even\":false}\n")

	do(t, f.config("find", `,"filter":{"at":{"$gt":{"$date":"2026-01-01T00:00:00Z"}}},"projection":{"a":1},"sort":[{"b":1},{"a":-1}],"limit":2,"batchSize":50`), "")
	all := f.sent("find")
	got := all[len(all)-1].String()
	for _, s := range []string{`"filter": {"at": {"$gt": {"$date":{"$numberLong":"1767225600000"}}}}`, `"projection": {"a": {"$numberInt":"1"}}`,
		`"sort": {"b": {"$numberInt":"1"},"a": {"$numberInt":"-1"}}`, `"limit": {"$numberLong":"2"}`, `"batchSize": {"$numberInt":"50"}`} {
		if !strings.Contains(strings.ReplaceAll(got, " ", ""), strings.ReplaceAll(s, " ", "")) {
			t.Errorf("the command has no %s: %s", s, got)
		}
	}
}

func TestMaxRows(t *testing.T) {
	f := newFake(t)
	f.add(numbered(5)...)
	do(t, f.config("find", `,"maxRows":5`), "").wants(t, f.all())
	do(t, f.config("find", `,"maxRows":4`), "").fails(t, "more than 4 documents (maxRows)")
	do(t, f.config("find", `,"maxRows":4,"limit":3`), "").wants(t, strings.Join(strings.SplitAfter(f.all(), "\n")[:3], ""))
	do(t, f.config("aggregate", `,"pipeline":[{"$match":{}}],"maxRows":4`), "").fails(t, "maxRows")
}

func TestAggregate(t *testing.T) {
	f := newFake(t)
	f.add(numbered(3)...)
	do(t, f.config("aggregate", `,"pipeline":"[{\"$sort\":{\"b\":1,\"a\":1}},{\"$limit\":3}]"`), "").wants(t, f.all())
	if got := f.sent("aggregate")[0].String(); !strings.Contains(strings.ReplaceAll(got, " ", ""), `{"$sort":{"b":{"$numberInt":"1"},"a":`) {
		t.Errorf("the order of the text is lost: %s", got)
	}
	n := len(f.sent("aggregate"))
	for _, p := range []string{`[{"$out":"x"}]`, `[{"$match":{}},{"$merge":{"into":"x"}}]`, `[{"$facet":{"a":[{"$out":"x"}]}}]`, `"[{\"$ou\\u0074\":\"x\"}]"`} {
		do(t, f.config("aggregate", `,"pipeline":`+p), "").fails(t, "allowWrite")
	}
	if len(f.sent("aggregate")) != n {
		t.Error("a refused pipeline was sent")
	}
	if r := do(t, f.config("aggregate", `,"allowWrite":true,"pipeline":[{"$out":"x"}]`), ""); r.code != 0 {
		t.Error(r.err)
	}
}

func TestInsert(t *testing.T) {
	f := newFake(t)
	in := "{\"_id\":1, \"at\":{\"$date\":\"2026-12-26T00:00:00Z\"}}\n\n{\"_id\":{\"$oid\":\"0123456789abcdef01234567\"},\"n\":5000000000}\n{\"_id\":3,\"s\":\"<é>\"}"
	want := strings.Replace(in, "\n\n", "\n", 1) + "\n"
	do(t, f.config("insert", `,"batchSize":2`), in).wants(t, want, "read 3 rows", "inserted 3")
	if got := f.all(); got != "{\"_id\":1,\"at\":{\"$date\":\"2026-12-26T00:00:00Z\"}}\n{\"_id\":{\"$oid\":\"0123456789abcdef01234567\"},\"n\":5000000000}\n{\"_id\":3,\"s\":\"<é>\"}\n" {
		t.Errorf("stored %s", got)
	}
	if n := len(f.sent("insert")); n != 2 {
		t.Errorf("%d batches, want 2", n)
	}

	again := in + "\n{\"_id\":4}\n"
	r := do(t, f.config("insert", ""), again)
	r.fails(t, "line 1: ", "the index _id_", "2 more rows", "inserted 1")
	if r.out != "" {
		t.Errorf("a failed batch was passed on: %s", r.out)
	}
	do(t, f.config("insert", `,"onDuplicate":"skip"`), again).wants(t, want+"{\"_id\":4}\n", "inserted 0, skipped 4")
}

func TestInsertOtherErrorIsNotSkipped(t *testing.T) {
	f := newFake(t)
	f.add(numbered(1)...)
	f.writeError = func(d bson.Raw) bson.D {
		if _, ok := lookup(d, "bad"); ok {
			return bson.D{{Key: "code", Value: int32(121)}, {Key: "errmsg", Value: "Document failed validation"},
				{Key: "errInfo", Value: bson.D{{Key: "value", Value: payload}}}}
		}
		return nil
	}
	do(t, f.config("insert", `,"onDuplicate":"skip"`), "{\"_id\":0}\n{\"bad\":1}\n{\"_id\":5}\n").fails(t,
		"line 2: MongoDB error 121: Document failed validation", "inserted 1, skipped 1")
}

func TestUpsert(t *testing.T) {
	f := newFake(t)
	f.add(bson.D{{Key: "_id", Value: 1}, {Key: "sku", Value: "a"}, {Key: "old", Value: true}})
	in := "{\"sku\":\"a\",\"n\":1}\n{\"sku\":\"b\",\"n\":2}\n{\"sku\":\"b\",\"n\":3}\n"
	do(t, f.config("upsert", `,"keyFields":["sku"]`), in).wants(t, in, "matched 2 (changed 2), upserted 1")
	if got := f.all(); !strings.HasPrefix(got, "{\"_id\":1,\"sku\":\"a\",\"n\":1}\n") || !strings.HasSuffix(got, "\"sku\":\"b\",\"n\":3}\n") {
		t.Errorf("stored %s", got)
	}
	do(t, f.config("upsert", `,"keyFields":["sku"],"merge":true`), "{\"sku\":\"a\",\"m\":1}\n").wants(t, "{\"sku\":\"a\",\"m\":1}\n", "changed 1")
	do(t, f.config("upsert", `,"keyFields":["sku"],"merge":true`), "{\"sku\":\"a\",\"m\":1}\n").wants(t, "{\"sku\":\"a\",\"m\":1}\n", "matched 1 (changed 0), upserted 0")
	if got := f.all(); !strings.HasPrefix(got, "{\"_id\":1,\"sku\":\"a\",\"n\":1,\"m\":1}\n") {
		t.Errorf("stored %s", got)
	}
}

func TestDelete(t *testing.T) {
	f := newFake(t)
	f.add(bson.D{{Key: "_id", Value: 1}, {Key: "c", Value: bson.D{{Key: "id", Value: "x"}}}}, bson.D{{Key: "_id", Value: 2}})
	in := "{\"c\":{\"id\":\"x\"}}\n{\"c\":{\"id\":\"y\"}}\n"
	do(t, f.config("delete", `,"keyFields":["c.id"]`), in).wants(t, in, "read 2 rows", "deleted 1")
	// Operators in a row are values, and a null names nothing.
	do(t, f.config("delete", `,"keyFields":["_id"]`), "{\"_id\":{\"$gt\":\"\"}}\n").wants(t, "{\"_id\":{\"$gt\":\"\"}}\n", "deleted 0")
	for in, text := range map[string]string{
		`{"_id":null}`: "is null", `{}`: "is missing", `{"_id":[1]}`: "is an array", `{"_id":1,"x":{"a":1,"b":1,"a":2}}`: "twice",
		`{"_id":"\ud800"}`: "half a character", `{"_id":123456789012345678901}`: "rounded",
	} {
		do(t, f.config("delete", `,"keyFields":["_id"]`), in).fails(t, "line 1: ", text)
	}
	do(t, f.config("delete", `,"keyFields":["_id.x"]`), `{"_id":1}`).fails(t, "not an object")
	if got := f.all(); got != "{\"_id\":2}\n" {
		t.Errorf("left %s", got)
	}
}

func TestBadRows(t *testing.T) {
	f := newFake(t)
	for in, text := range map[string]string{
		payload: "not a JSON object", `[1]`: "not a JSON object", `{"a":{"$oid":"` + payload + `"}}`: "Extended JSON", "{\"a\":\"\xff\"}": "UTF-8",
		`{"a\u0000b":1}`: "zero byte", `{"$set":{"a":1}}`: "begins with $", strings.Repeat(`{"a":`, 191) + "1" + strings.Repeat("}", 191): "nested",
		`{"a":[` + strings.Repeat("0,", maxValues) + `0]}`: "values",
		`{"a":"` + strings.Repeat("x", maxRow) + `"}`:      "more than 32 MiB",
		`{"a":"` + strings.Repeat("x", maxDocument) + `"}`: "more than 16 MiB",
	} {
		do(t, f.config("insert", ""), "{}\n"+in).fails(t, "line 2: ", text)
	}
	do(t, f.config("upsert", `,"keyFields":["a"],"merge":true`), `{"a":1,"b.c":2}`).fails(t, "a dot in it")
	if len(f.sent("insert")) != 0 {
		t.Error("something was sent")
	}
}

func TestServerErrorsAreMasked(t *testing.T) {
	f := newFake(t)
	f.fail["find"] = failure(2, "BadValue", "can't use 12345 as { a: \""+payload+"\" }")
	do(t, f.config("find", ""), "").fails(t, "find on shop.orders: MongoDB error 2 (BadValue): can’t use … as …")
	f.fail["find"] = failure(43, "CursorNotFound", "cursor id 77 not found")
	do(t, f.config("find", ""), "").fails(t, "MongoDB error 43 (CursorNotFound)", "smaller batchSize")
	// Texts without a code, with a value that nothing marks, or of another
	// kind of error.
	bad := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "bad document: " + payload}}
	f.fail["find"], f.fail["insert"] = bad, bad
	do(t, f.config("find", ""), "").fails(t, "MongoDB error 0: bad document…")
	do(t, f.config("insert", ""), "{}").fails(t, "MongoDB error 0: bad document…")
	f.fail["find"] = append(slices.Clone(bad), bson.E{Key: "errorLabels", Value: bson.A{"NetworkError"}})
	do(t, f.config("find", ""), "").fails(t, "MongoDB error 0: bad document…")
	f.fail["insert"] = bson.D{{Key: "n", Value: int32(0)}, ok1, {Key: "writeErrors", Value: bson.A{
		bson.D{{Key: "index", Value: int32(0)}, {Key: "code", Value: int32(17262)}, {Key: "errmsg", Value: "language override unsupported: " + payload}}}}}
	do(t, f.config("insert", ""), "{}").fails(t, "line 1: MongoDB error 17262: language override unsupported…")
	concern := bson.E{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: int32(64)}, {Key: "codeName", Value: "WriteConcernFailed"}, {Key: "errmsg", Value: "timed out: " + payload}}}
	f.fail["insert"] = bson.D{{Key: "n", Value: int32(1)}, ok1, concern}
	do(t, f.config("insert", ""), "{}").fails(t, "not to a majority", "MongoDB error 64", "timed out…")
	f.fail["aggregate"] = append(cursor("firstBatch", nil, false), concern)
	do(t, f.config("aggregate", `,"allowWrite":true,"pipeline":[{"$out":"x"}]`), "").fails(t, "not to a majority", "MongoDB error 64")
	f.fail["update"] = failure(13, "Unauthorized", "not authorized on shop to execute command { update: \""+payload+"\" }")
	do(t, f.config("upsert", `,"keyFields":["a"]`), `{"a":1}`).fails(t, "MongoDB error 13 (Unauthorized): not authorized on shop", "readWrite")
	for in, want := range map[string]string{
		`Unknown modifier: $foo`: `Unknown modifier…`, `it's 'x' and 'y'`: `it’s …`, strings.Repeat("a", 400): strings.Repeat("a", 300) + "…",
	} {
		if got := masked(in); got != want {
			t.Errorf("masked %q: %q, want %q", in, got, want)
		}
	}
}

func TestEnvironmentCannotTurnOnTheLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	t.Setenv("MONGODB_LOG_ALL", "debug")
	t.Setenv("MONGODB_LOG_PATH", path)
	f := newFake(t)
	do(t, f.config("insert", ""), `{"a":"`+payload+`"}`).wants(t, `{"a":"`+payload+`"}`+"\n")
	if b, err := os.ReadFile(path); err == nil {
		t.Errorf("the driver logged %s", b)
	}
}

func TestTimeouts(t *testing.T) {
	for _, addr := range []string{rilltest.Silent(t), closed(t)} {
		begin := time.Now()
		do(t, fmt.Sprintf(`{"mode":"find","hosts":[%q],"database":"d","collection":"c","connectTimeoutMs":800}`, addr), "").fails(t, "no usable server at "+addr, "connectTimeoutMs")
		if d := time.Since(begin); d > 4*time.Second {
			t.Errorf("it took %v", d)
		}
	}
	f := newFake(t)
	f.hang = make(chan struct{})
	defer close(f.hang)
	do(t, f.config("find", `,"timeoutMs":500`), "").fails(t, "more than 500 ms (timeoutMs)")

	set := newFake(t)
	set.replicaSet = "rs0"
	do(t, set.config("find", `,"replicaSet":"rs0"`), "").wants(t, "")
	do(t, strings.Replace(set.config("find", `,"replicaSet":"other"`), "5000", "800", 1), "").fails(t, "replicaSet")
}

func closed(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	defer l.Close()
	return l.Addr().String()
}

// A stop ends the node soon and without an error, whatever it waits for.
func TestStop(t *testing.T) {
	stopped := func(t *testing.T, cfg string, in io.Reader, out io.Writer, ready func() bool) string {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var errb rilltest.Buffer
		done := make(chan int, 1)
		path := rilltest.Config(t, cfg)
		go func() { done <- run(ctx, options{configPath: path}, in, out, &errb) }()
		for i := 0; !ready() && i < 500; i++ {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		select {
		case code := <-done:
			if code != 0 {
				t.Errorf("exit %d: %s", code, errb.String())
			}
		case <-time.After(4 * time.Second):
			t.Error("it goes on")
		}
		return errb.String()
	}
	t.Run("input", func(t *testing.T) {
		f := newFake(t)
		in, w := io.Pipe()
		defer w.Close()
		go io.WriteString(w, "{\"_id\":1}\n{\"_id\":2}\n")
		log := stopped(t, f.config("insert", `,"batchSize":2`), in, io.Discard, func() bool { return len(f.sent("insert")) > 0 })
		if !strings.Contains(log, "stopped before the end of the input") {
			t.Error(log)
		}
	})
	t.Run("server", func(t *testing.T) {
		f := newFake(t)
		f.hang = make(chan struct{})
		defer close(f.hang)
		stopped(t, f.config("find", ""), strings.NewReader(""), io.Discard, func() bool { return len(f.sent("find")) > 0 })
	})
	t.Run("output", func(t *testing.T) {
		f := newFake(t)
		in, w := io.Pipe() // nobody reads
		defer in.Close()
		stopped(t, f.config("insert", ""), strings.NewReader(`{"_id":1}`), w, func() bool { return len(f.sent("insert")) > 0 })
	})
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func TestOutputFails(t *testing.T) {
	f := newFake(t)
	f.add(numbered(1)...)
	for _, mode := range []string{"find", "insert"} {
		var errb rilltest.Buffer
		code := run(context.Background(), options{configPath: rilltest.Config(t, f.config(mode, ""))}, strings.NewReader("{}"), brokenWriter{}, &errb)
		if code != 1 || !strings.Contains(errb.String(), "writing: broken pipe") {
			t.Errorf("%s: exit %d, %s", mode, code, errb.String())
		}
	}
}

// An answer that makes the driver panic fails the node with a message.
func TestAnswerThatNamesNoRow(t *testing.T) {
	f := newFake(t)
	answer := bson.D{{Key: "n", Value: int32(0)}, ok1, {Key: "writeErrors", Value: bson.A{
		bson.D{{Key: "index", Value: int32(9)}, {Key: "code", Value: int32(2)}, {Key: "errmsg", Value: "x"}}}}}
	f.fail["update"], f.fail["insert"] = answer, answer
	do(t, f.config("upsert", `,"keyFields":["a"]`), `{"a":1}`).fails(t, "an answer that cannot be read")
	do(t, f.config("insert", ""), `{"a":1}`).fails(t, "MongoDB error 2")
}

func TestReadingBatchSize(t *testing.T) {
	f := newFake(t)
	do(t, f.config("find", ""), "")
	do(t, f.config("aggregate", `,"pipeline":[{"$match":{}}]`), "")
	if v, ok := lookup(f.sent("find")[0], "batchSize"); !ok || v.AsInt64() != defaultBatchSize {
		t.Errorf("find: %v", v)
	}
	if v, ok := lookup(f.sent("aggregate")[0], "cursor.batchSize"); !ok || v.AsInt64() != defaultBatchSize {
		t.Errorf("aggregate: %v", v)
	}
}

func TestWritesWantAMajority(t *testing.T) {
	f := newFake(t)
	do(t, f.config("insert", ""), "{}")
	do(t, f.config("upsert", `,"keyFields":["a"]`), `{"a":1}`)
	do(t, f.config("delete", `,"keyFields":["a"]`), `{"a":1}`)
	do(t, f.config("aggregate", `,"allowWrite":true,"pipeline":[{"$out":"x"}]`), "")
	for _, name := range []string{"insert", "update", "delete", "aggregate"} {
		if v, ok := lookup(f.sent(name)[0], "writeConcern.w"); !ok || v.StringValue() != "majority" {
			t.Errorf("%s: %v", name, v)
		}
	}
}

// Mode delete holds and counts the keys, not the rows they came from.
func TestDeleteKeepsOnlyKeys(t *testing.T) {
	c := &config{Mode: modeDelete, KeyFields: []string{"k"}}
	must(t, c.checkKeys())
	text := []byte(`{"k":"` + strings.Repeat("k", 100) + `","a":"` + strings.Repeat("x", 1<<20) + `"}`)
	rows := make([]row, 60)
	got := kept(func() {
		for i := range rows {
			var err error
			rows[i], err = c.row(text)
			must(t, err)
		}
	})
	if got > 8<<20 {
		t.Errorf("60 rows of 1 MiB keep %d MiB", got>>20)
	}
	if n := rows[0].size; n < 100 || n > 200 {
		t.Errorf("a key of 100 bytes counts as %d", n)
	}
	c.Mode = modeUpsert
	if one, err := c.row([]byte(`{"k":"abc"}`)); err != nil || one.size <= len(one.doc) {
		t.Errorf("an upsert counts %d, its document has %d: %v", one.size, len(one.doc), err)
	}
}
