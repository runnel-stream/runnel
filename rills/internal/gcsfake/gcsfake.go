// Package gcsfake is a small in-memory stand-in for the Google Cloud
// Storage JSON and upload APIs, for the gcs rills' tests: object listing
// (prefix, delimiter, pages), metadata and media reads, multipart and
// resumable uploads, and deletes. Point the Go client at it with STORAGE_EMULATOR_HOST.
package gcsfake

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Object is a stored object.
type Object struct {
	Data        []byte
	ContentType string
	Created     time.Time
	Updated     time.Time // later when its metadata or storage class changed
	Generation  int64
}

// Server is the stand-in.
type Server struct {
	// PageSize is the most objects and prefixes a listing page holds.
	PageSize int

	t       testing.TB
	srv     *httptest.Server
	mu      sync.Mutex
	objects map[string]map[string]*Object // bucket, name
	uploads map[string]*upload
	gen     int64
	delays  map[string]time.Duration // by operation
	fails   map[string]failure       // by operation
	drops   map[string]int           // requests still to be dropped, by operation
	counts  map[string]int           // requests, by operation
	last    map[string]Request       // by operation
	cut     *cut                     // of the bodies of reads; nil: none
}

// ops are the operations Delay, Fail and the like know: read is a request for an
// object's metadata or content, write any request of an upload, delete one
// that removes an object.
var ops = []string{"read", "list", "write", "delete"}

// Request is what LastRequest tells of a request.
type Request struct{ Proto, UserAgent string }

// cut is how CutBody shortens the content of reads.
type cut struct{ after, times int }

type failure struct {
	status  int
	message string
	times   int // requests still to fail; below 0: all
}

type upload struct {
	bucket, name, contentType string
	data                      []byte
}

// New starts a stand-in with the objects given as "bucket/name" → content,
// sets STORAGE_EMULATOR_HOST for t and stops the server when t ends.
func New(t testing.TB, objects map[string]string) *Server {
	t.Helper()
	s := start(t, objects, httptest.NewServer)
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(s.srv.URL, "http://"))
	return s
}

// NewHTTP2 is New over TLS and HTTP/2, which GCS speaks: Drop and CutBody
// reset the request's stream there and leave the connection. Until t ends
// http.DefaultTransport is one that trusts the server's certificate.
func NewHTTP2(t testing.TB, objects map[string]string) *Server {
	t.Helper()
	s := start(t, objects, func(h http.Handler) *httptest.Server {
		srv := httptest.NewUnstartedServer(h)
		srv.EnableHTTP2 = true
		srv.StartTLS()
		return srv
	})
	before := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = before })
	http.DefaultTransport = s.srv.Client().Transport
	t.Setenv("STORAGE_EMULATOR_HOST", s.srv.URL)
	return s
}

func start(t testing.TB, objects map[string]string, serve func(http.Handler) *httptest.Server) *Server {
	t.Helper()
	s := &Server{PageSize: 2, t: t, objects: map[string]map[string]*Object{}, uploads: map[string]*upload{},
		delays: map[string]time.Duration{}, fails: map[string]failure{},
		drops: map[string]int{}, counts: map[string]int{}, last: map[string]Request{}}
	for k, v := range objects {
		b, n, _ := strings.Cut(k, "/")
		s.Put(b, n, []byte(v), "application/octet-stream")
	}
	s.srv = serve(http.HandlerFunc(s.serve))
	t.Cleanup(s.srv.Close)
	return s
}

// Close stops the server, once the requests it has are done with, before t
// ends.
func (s *Server) Close() { s.srv.Close() }

// Put stores an object.
func (s *Server) Put(bucket, name string, data []byte, contentType string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.objects[bucket] == nil {
		s.objects[bucket] = map[string]*Object{}
	}
	s.gen++
	s.objects[bucket][name] = &Object{Data: data, ContentType: contentType,
		Created: made, Updated: made, Generation: s.gen}
}

// made is every object's time but for SetCreated and SetUpdated.
var made = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

// SetCreated sets the time a stored object was made, and that of its last
// update to the same.
func (s *Server) SetCreated(bucket, name string, at time.Time) {
	s.SetUpdated(bucket, name, at)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[bucket][name].Created = at
}

// SetUpdated sets the time of a stored object's last update.
func (s *Server) SetUpdated(bucket, name string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o := *s.objects[bucket][name]
	o.Updated = at
	s.objects[bucket][name] = &o
}

// Get returns a stored object, or nil.
func (s *Server) Get(bucket, name string) *Object {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.objects[bucket][name]
}

// Delay makes the server wait d before it does what a request of op (read,
// list, write or delete) asks. A request whose client gives up first does nothing.
func (s *Server) Delay(op string, d time.Duration) {
	s.t.Helper()
	s.check("Delay", op)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delays[op] = d
}

// Fail makes the server answer every request of op (read, list, write or delete)
// with status and message, and change nothing.
func (s *Server) Fail(op string, status int, message string) {
	s.t.Helper()
	s.check("Fail", op)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fails[op] = failure{status, message, -1}
}

// FailTimes is Fail for the next times requests of op only.
func (s *Server) FailTimes(op string, status int, message string, times int) {
	s.t.Helper()
	s.check("FailTimes", op)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fails[op] = failure{status, message, times}
}

// Drop makes the server close the connection of the next times requests of
// op (read, list, write or delete) without an answer, and change nothing.
func (s *Server) Drop(op string, times int) {
	s.t.Helper()
	s.check("Drop", op)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drops[op] = times
}

// CutBody makes the server break the connection after the first after bytes
// of the content, for the next times reads of an object's content (below 0:
// all). The headers still promise the whole.
func (s *Server) CutBody(after, times int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cut = &cut{after, times}
}

// LastRequest is the last request of op (read, list, write or delete).
func (s *Server) LastRequest(op string) Request {
	s.t.Helper()
	s.check("LastRequest", op)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last[op]
}

// Requests counts the requests of op (read, list, write or delete),
// answered or not.
func (s *Server) Requests(op string) int {
	s.t.Helper()
	s.check("Requests", op)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[op]
}

func (s *Server) check(caller, op string) {
	s.t.Helper()
	if !slices.Contains(ops, op) {
		s.t.Fatalf("gcsfake: %s(%q): no such operation", caller, op)
	}
}

// operation names the operation of a request by its method and escaped
// path.
func operation(method, p string) string {
	if strings.HasPrefix(p, "/upload/") {
		return "write"
	}
	if rest, ok := strings.CutPrefix(p, "/storage/v1/b/"); ok {
		_, objPath, _ := strings.Cut(rest, "/o")
		if objPath == "" {
			return "list"
		}
		if method == http.MethodDelete {
			return "delete"
		}
	}
	return "read"
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	p := r.URL.EscapedPath()
	op := operation(r.Method, p)
	s.mu.Lock()
	s.counts[op]++
	s.last[op] = Request{r.Proto, r.UserAgent()}
	delay, fail := s.delays[op], s.fails[op]
	if fail.times > 0 {
		s.fails[op] = failure{fail.status, fail.message, fail.times - 1}
	}
	drop := s.drops[op] > 0
	if drop {
		s.drops[op]--
	}
	s.mu.Unlock()
	if drop {
		io.Copy(io.Discard, r.Body)
		panic(http.ErrAbortHandler) // closes the connection
	}
	if delay > 0 {
		// The body is read first: the server notices that the client went
		// away only after that.
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	if fail.times != 0 {
		io.Copy(io.Discard, r.Body)
		jsonError(w, fail.status, fail.message)
		return
	}
	switch {
	case strings.HasPrefix(p, "/upload/storage/v1/b/"):
		s.upload(w, r, strings.TrimPrefix(p, "/upload/storage/v1/b/"))
	case strings.HasPrefix(p, "/storage/v1/b/"):
		rest := strings.TrimPrefix(p, "/storage/v1/b/")
		bucket, objPath, _ := strings.Cut(rest, "/o")
		bucket = unescape(bucket)
		if objPath == "" {
			s.list(w, r, bucket)
			return
		}
		if op == "delete" {
			s.delete(w, bucket, unescape(strings.TrimPrefix(objPath, "/")), r.URL.Query().Get("ifGenerationMatch"))
			return
		}
		s.object(w, r, bucket, unescape(strings.TrimPrefix(objPath, "/")), r.URL.Query().Get("alt") == "media")
	default:
		// XML API reads: /bucket/object.
		bucket, name, ok := strings.Cut(strings.TrimPrefix(p, "/"), "/")
		if !ok || r.Method != http.MethodGet {
			http.Error(w, "gcsfake: unhandled "+r.Method+" "+p, http.StatusNotImplemented)
			return
		}
		s.object(w, r, unescape(bucket), unescape(name), true)
	}
}

func unescape(s string) string {
	u, err := url.PathUnescape(s)
	if err != nil {
		return s
	}
	return u
}

func jsonError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	fmt.Fprintf(w, `{"error":{"code":%d,"message":%q}}`, code, msg)
}

func (s *Server) meta(bucket, name string, o *Object) map[string]any {
	return map[string]any{
		"kind": "storage#object", "bucket": bucket, "name": name, "size": strconv.Itoa(len(o.Data)),
		"contentType": o.ContentType, "updated": o.Updated.Format(time.RFC3339Nano),
		"timeCreated": o.Created.Format(time.RFC3339Nano),
		"generation":  strconv.FormatInt(o.Generation, 10), "metageneration": "1",
		"crc32c": base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil,
			crc32.Checksum(o.Data, crc32.MakeTable(crc32.Castagnoli)))),
	}
}

// delete removes an object, if it has the wanted generation ("": any).
func (s *Server) delete(w http.ResponseWriter, bucket, name, generation string) {
	s.mu.Lock()
	o, ok := s.objects[bucket][name]
	wrong := ok && generation != "" && generation != strconv.FormatInt(o.Generation, 10)
	if !wrong {
		delete(s.objects[bucket], name)
	}
	s.mu.Unlock()
	if wrong {
		jsonError(w, http.StatusPreconditionFailed, "At least one of the pre-conditions you specified did not hold.")
		return
	}
	if !ok {
		jsonError(w, http.StatusNotFound, "No such object: "+bucket+"/"+name)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) object(w http.ResponseWriter, r *http.Request, bucket, name string, media bool) {
	o := s.Get(bucket, name)
	if o == nil {
		jsonError(w, http.StatusNotFound, "No such object: "+bucket+"/"+name)
		return
	}
	if !media {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.meta(bucket, name, o))
		return
	}
	w.Header().Set("Content-Type", o.ContentType)
	w.Header().Set("X-Goog-Generation", strconv.FormatInt(o.Generation, 10))
	w.Header().Set("X-Goog-Metageneration", "1")
	w.Header().Set("Content-Length", strconv.Itoa(len(o.Data)))
	if after, ok := s.cutAt(); ok && after < len(o.Data) {
		w.Write(o.Data[:after])
		http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler) // closes the connection
	}
	w.Write(o.Data)
}

// cutAt says whether to cut this read's content, and where.
func (s *Server) cutAt() (after int, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cut == nil || s.cut.times == 0 {
		return 0, false
	}
	s.cut.times--
	return s.cut.after, true
}

func (s *Server) list(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	prefix, delim, token := q.Get("prefix"), q.Get("delimiter"), q.Get("pageToken")
	s.mu.Lock()
	objs, ok := s.objects[bucket]
	if !ok {
		s.mu.Unlock()
		jsonError(w, http.StatusNotFound, "The specified bucket does not exist.")
		return
	}
	type entry struct {
		key    string
		prefix bool
	}
	seen := map[string]bool{}
	var entries []entry
	for name := range objs {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		if delim != "" {
			if i := strings.Index(name[len(prefix):], delim); i >= 0 {
				pre := name[:len(prefix)+i+len(delim)]
				if !seen[pre] {
					seen[pre] = true
					entries = append(entries, entry{pre, true})
				}
				continue
			}
		}
		entries = append(entries, entry{name, false})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].key < entries[j].key })
	var items []map[string]any
	prefixes := []string{}
	next := ""
	n := 0
	for _, e := range entries {
		if e.key <= token && token != "" {
			continue
		}
		if n == s.PageSize {
			next = items0(items, prefixes)
			break
		}
		n++
		if e.prefix {
			prefixes = append(prefixes, e.key)
		} else {
			item := s.meta(bucket, e.key, objs[e.key])
			// A listing tells the times only when it is asked for them.
			for _, k := range []string{"timeCreated", "updated"} {
				if fields := r.URL.Query().Get("fields"); fields != "" && !strings.Contains(fields, k) {
					delete(item, k)
				}
			}
			items = append(items, item)
		}
	}
	s.mu.Unlock()
	resp := map[string]any{"kind": "storage#objects", "items": items, "prefixes": prefixes}
	if next != "" {
		resp["nextPageToken"] = next
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// items0 is the greatest key of a page: the token of the next page.
func items0(items []map[string]any, prefixes []string) string {
	last := ""
	for _, it := range items {
		if n := it["name"].(string); n > last {
			last = n
		}
	}
	for _, p := range prefixes {
		if p > last {
			last = p
		}
	}
	return last
}

func (s *Server) upload(w http.ResponseWriter, r *http.Request, rest string) {
	bucket, _, _ := strings.Cut(rest, "/")
	bucket = unescape(bucket)
	q := r.URL.Query()
	switch {
	case q.Get("upload_id") != "":
		s.resumablePut(w, r, q.Get("upload_id"))
	case q.Get("uploadType") == "multipart":
		mt, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || !strings.HasPrefix(mt, "multipart/") {
			http.Error(w, "gcsfake: not multipart", http.StatusBadRequest)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		part, err := mr.NextPart()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var md struct{ Name, ContentType string }
		json.NewDecoder(part).Decode(&md)
		part, err = mr.NextPart()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data, err := io.ReadAll(part)
		if err != nil {
			return // the client went away: no object
		}
		if md.ContentType == "" {
			md.ContentType = part.Header.Get("Content-Type")
		}
		s.finish(w, bucket, md.Name, md.ContentType, data)
	case q.Get("uploadType") == "resumable":
		var md struct{ Name, ContentType string }
		json.NewDecoder(r.Body).Decode(&md)
		if md.Name == "" {
			md.Name = q.Get("name")
		}
		s.mu.Lock()
		s.gen++
		id := strconv.FormatInt(s.gen, 10)
		s.uploads[id] = &upload{bucket: bucket, name: md.Name, contentType: md.ContentType}
		s.mu.Unlock()
		w.Header().Set("Location", s.srv.URL+"/upload/storage/v1/b/"+url.PathEscape(bucket)+"/o?uploadType=resumable&upload_id="+id)
		w.WriteHeader(http.StatusOK)
	default:
		http.Error(w, "gcsfake: unhandled upload "+r.URL.String(), http.StatusNotImplemented)
	}
}

func (s *Server) resumablePut(w http.ResponseWriter, r *http.Request, id string) {
	s.mu.Lock()
	u := s.uploads[id]
	s.mu.Unlock()
	if u == nil {
		jsonError(w, http.StatusNotFound, "no such upload")
		return
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return // the client went away: it sends the chunk again, or gives up
	}
	u.data = append(u.data, data...)
	// Content-Range: bytes a-b/total, bytes a-b/*, or bytes */total.
	cr := r.Header.Get("Content-Range")
	final := cr != "" && !strings.HasSuffix(cr, "/*")
	if !final {
		// What GCS answers a client that sends X-GUploader-No-308, as the
		// Go client does.
		w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", len(u.data)-1))
		w.Header().Set("X-Http-Status-Code-Override", "308")
		w.WriteHeader(http.StatusOK)
		return
	}
	s.mu.Lock()
	delete(s.uploads, id)
	s.mu.Unlock()
	s.finish(w, u.bucket, u.name, u.contentType, u.data)
}

func (s *Server) finish(w http.ResponseWriter, bucket, name, contentType string, data []byte) {
	s.Put(bucket, name, bytes.Clone(data), contentType)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.meta(bucket, name, s.Get(bucket, name)))
}
