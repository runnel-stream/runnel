package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const (
	user = "es-SENTINEL-user"
	pass = "pa ss/SENTINEL+word"
)

var apiKey = base64.StdEncoding.EncodeToString([]byte("key-id:SENTINEL-api-key"))

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type obj = map[string]any

func with(c, more obj) string {
	for k, v := range more {
		c[k] = v
	}
	b, _ := json.Marshal(c)
	return string(b)
}

func searchConf(url string, more obj) string {
	return with(obj{"mode": "search", "url": url, "index": "things"}, more)
}

func bulkConf(url string, more obj) string {
	return with(obj{"mode": "bulk", "url": url, "index": "things"}, more)
}

// creds makes a credentials directory where the credential "es" has keys.
func creds(t *testing.T, keys map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	must(t, os.MkdirAll(filepath.Join(dir, "es"), 0o755))
	for k, v := range keys {
		must(t, os.WriteFile(filepath.Join(dir, "es", k), []byte(v), 0o600))
	}
	return dir
}

type result struct {
	code     int
	out, err string
}

func runES(t *testing.T, credentials, config, stdin string) result {
	t.Helper()
	return runCtx(t, t.Context(), credentials, config, strings.NewReader(stdin))
}

func runCtx(t *testing.T, ctx context.Context, credentials, config string, stdin io.Reader) result {
	t.Helper()
	var out, errb rilltest.Buffer
	code := run(ctx, options{configPath: rilltest.Config(t, config), credentialsDir: credentials, retryWait: time.Millisecond}, stdin, &out, &errb)
	r := result{code, out.String(), errb.String()}
	for _, s := range []string{"SENTINEL", apiKey, base64.StdEncoding.EncodeToString([]byte(user + ":" + pass)), "DOC-", "BEGIN CERT"} {
		if strings.Contains(r.err, s) {
			t.Errorf("the log has %q: %s", s, r.err)
		}
	}
	return r
}

func wantFail(t *testing.T, r result, parts ...string) {
	t.Helper()
	if r.code != 1 || strings.Count(r.err, "\n") != 1 {
		t.Errorf("exit %d, log %q, want 1 and one line", r.code, r.err)
	}
	wantLog(t, r, parts...)
}

func wantOK(t *testing.T, r result, parts ...string) {
	t.Helper()
	if r.code != 0 || strings.Count(r.err, "\n") != 1 {
		t.Errorf("exit %d, log %q, want 0 and one line", r.code, r.err)
	}
	wantLog(t, r, parts...)
}

func wantLog(t *testing.T, r result, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(r.err, p) {
			t.Errorf("the log %q does not mention %q", r.err, p)
		}
	}
}

func wantOut(t *testing.T, r result, want string) {
	t.Helper()
	if r.out != want {
		t.Errorf("output %q, want %q", r.out, want)
	}
}

func TestSearchPages(t *testing.T) {
	for _, n := range []int{0, 1, 9, 10, 11, 25, 30} {
		f := newFake(t).fill(n)
		r := runES(t, "", searchConf(f.URL, obj{"pageSize": 10, "flatten": true}), "ignored\n")
		wantOK(t, r, fmt.Sprintf("read %d document", n))
		want := ""
		for i := range n {
			want += fmt.Sprintf("{\"_id\":\"d%d\",\"n\":%d}\n", i, i)
		}
		wantOut(t, r, want)
		if f.open() != 0 {
			t.Errorf("%d documents: a scroll was left open", n)
		}
		if next := f.count("POST", "/_search/scroll"); next != max(0, (n-1)/10) {
			t.Errorf("%d documents: %d further pages asked for", n, next)
		}
	}
}

func TestSearchRequest(t *testing.T) {
	f := newFake(t).fill(1)
	wantOK(t, runES(t, "", searchConf(f.URL+"/base/", obj{"index": "a-*,-a-old,.hidden"}), ""))
	r := f.requests[0]
	if r.path != "/base/a-*,-a-old,.hidden/_search" || r.query != "scroll=5m" {
		t.Errorf("path %q, query %q", r.path, r.query)
	}
	if r.body != `{"query":{"match_all":{}},"size":1000,"sort":["_doc"],"track_total_hits":true}` {
		t.Errorf("body %s", r.body)
	}
	f = newFake(t).fill(1)
	wantOK(t, runES(t, "", searchConf(f.URL, obj{"query": obj{"term": obj{"a": "b"}}, "sort": []any{obj{"n": "desc"}}, "source": []string{"n", "a.*"}, "limit": 7}), ""))
	if got := f.requests[0].body; got != `{"_source":["n","a.*"],"query":{"term":{"a":"b"}},"size":7,"sort":[{"n":"desc"}],"track_total_hits":true}` {
		t.Errorf("body %s", got)
	}
}

func TestSearchRows(t *testing.T) {
	f := newFake(t)
	f.put("a", "{\n  \"big\": 12345678901234567890,\r\n  \"t\": \"x\\ny <&>\", \"f\": 1.0 }")
	wantOut(t, runES(t, "", searchConf(f.URL, nil), ""), `{"_index":"things","_id":"a","_source":{   "big": 12345678901234567890,    "t": "x\ny <&>", "f": 1.0 }}`+"\n")
	wantOut(t, runES(t, "", searchConf(f.URL, obj{"flatten": true}), ""), `{"_id":"a","big":12345678901234567890,"t":"x\ny <&>","f":1.0}`+"\n")
	wantOut(t, runES(t, "", searchConf(f.URL, obj{"sort": []any{"n"}, "source": []string{}}), ""),
		`{"_index":"things","_id":"a","_source":{   "big": 12345678901234567890,    "t": "x\ny <&>", "f": 1.0 },"sort":[1]}`+"\n")
	f = newFake(t)
	f.put("a", `{"_id":"other","b":{}}`)
	wantOut(t, runES(t, "", searchConf(f.URL, obj{"flatten": true}), ""), `{"_id":"a","b":{}}`+"\n")
	f = newFake(t)
	f.put("a", `{}`)
	wantOut(t, runES(t, "", searchConf(f.URL, obj{"flatten": true}), ""), `{"_id":"a"}`+"\n")
}

func TestSearchLimits(t *testing.T) {
	f := newFake(t).fill(25)
	r := runES(t, "", searchConf(f.URL, obj{"pageSize": 10, "limit": 12}), "")
	wantOK(t, r, "read 12 documents")
	if n := strings.Count(r.out, "\n"); n != 12 {
		t.Errorf("%d rows", n)
	}
	r = runES(t, "", searchConf(f.URL, obj{"pageSize": 10, "maxRows": 24}), "")
	wantFail(t, r, "25 hits", "maxRows (24)", "no row was written")
	wantOut(t, r, "")
	wantOK(t, runES(t, "", searchConf(f.URL, obj{"maxRows": 25}), ""))
	if f.open() != 0 {
		t.Error("a scroll was left open")
	}
}

// The search starts after the input has ended.
func TestSearchWaitsForInput(t *testing.T) {
	f := newFake(t).fill(1)
	in, out := io.Pipe()
	go func() {
		_, _ = out.Write([]byte("a row\n"))
		time.Sleep(50 * time.Millisecond)
		if f.count("POST", "/_search") != 0 {
			t.Error("the search began before the end of the input")
		}
		out.Close()
	}()
	wantOK(t, runCtx(t, t.Context(), "", searchConf(f.URL, nil), in))
}

// Hits that are missing fail the node, though the server answers 200.
func TestSearchIncomplete(t *testing.T) {
	answer := func(more string) string {
		return `{"_scroll_id":"s","timed_out":false,` + more + `}`
	}
	const hits = `"hits":{"total":{"value":2,"relation":"eq"},"hits":[{"_index":"i","_id":"1","_source":{}}]}`
	for name, c := range map[string]struct{ body, want string }{
		"shard":     {answer(`"_shards":{"failed":1,"failures":[{"reason":{"type":"es_rejected","reason":"queue"}}]},` + hits), "1 shard failed, so hits are missing: es_rejected: queue"},
		"time":      {`{"_scroll_id":"s","timed_out":true,` + hits + `}`, "hits are missing"},
		"no more":   {answer(hits), "gave 1 of 2 hits and then no more"},
		"not exact": {answer(`"hits":{"total":{"value":2,"relation":"gte"},"hits":[]}`), "no exact number"},
		"no total":  {answer(`"hits":{"hits":[]}`), "no exact number"},
		"other":     {`{"hello":1}`, "is url an Elasticsearch"},
		"array":     {`[]`, "is url an Elasticsearch"},
		"not JSON":  {`<html>`, "not JSON"},
		"bad hit":   {answer(`"hits":{"total":{"value":2,"relation":"eq"},"hits":[1]}`), "a hit has no _index and _id"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			f.hook = func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodDelete:
				case strings.HasSuffix(r.URL.Path, "/scroll"):
					fmt.Fprint(w, answer(`"hits":{"total":{"value":2,"relation":"eq"},"hits":[]}`))
				default:
					fmt.Fprint(w, c.body)
				}
			}
			wantFail(t, runES(t, "", searchConf(f.URL, nil), ""), c.want)
			if want := strings.Count(c.body, "_scroll_id"); f.count("DELETE", "/_search/scroll") != want {
				t.Errorf("%d scrolls closed, want %d", f.count("DELETE", "/_search/scroll"), want)
			}
		})
	}
}

// A page that may have been given is not asked for again, one that was
// refused is.
func TestSearchPageRetry(t *testing.T) {
	for _, c := range []struct {
		status, code int
		limit        int
	}{{429, 0, 0}, {503, 0, 0}, {502, 1, 0}, {500, 1, 0}, {429, 1, 20}} {
		f := newFake(t).fill(25)
		var n atomic.Int32
		f.hook = func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/scroll") && n.Add(1) == 1 {
				refuse(w, c.status, "busy_exception", "later")
			}
		}
		r := runES(t, "", searchConf(f.URL, obj{"pageSize": 10, "limit": c.limit}), "")
		if r.code != c.code || f.open() != 0 {
			t.Errorf("%d: exit %d, %d scrolls open: %s", c.status, r.code, f.open(), r.err)
		}
		if c.code == 0 && strings.Count(r.out, "\n") != 25 {
			t.Errorf("%d: %d rows", c.status, strings.Count(r.out, "\n"))
		}
	}
	// A connection that breaks.
	f := newFake(t).fill(25)
	f.hook = func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/scroll") {
			panic(http.ErrAbortHandler)
		}
	}
	wantFail(t, runES(t, "", searchConf(f.URL, obj{"pageSize": 10}), ""), "the next page of the search")
	if f.open() != 0 || f.count("POST", "/scroll") != 1 {
		t.Errorf("%d scrolls open, %d tries", f.open(), f.count("POST", "/scroll"))
	}
}

func TestSearchError(t *testing.T) {
	f := newFake(t)
	f.hook = func(w http.ResponseWriter, r *http.Request) {
		refuse(w, 404, "index_not_found_exception", "no such index "+strings.Repeat("é", 1000)+user)
	}
	r := runES(t, "", searchConf(f.URL, nil), "")
	wantFail(t, r, "the search: HTTP 404 index_not_found_exception: no such index", "…")
	if len(r.err) > 800 {
		t.Errorf("a log of %d bytes", len(r.err))
	}
}

func TestSearchPageTooLarge(t *testing.T) {
	f := newFake(t)
	f.hook = func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			_, _ = io.Copy(w, io.LimitReader(rowsOf(strings.Repeat("x", 1<<16)), maxPage+2))
		}
	}
	wantFail(t, runES(t, "", searchConf(f.URL, nil), ""), "more than 64 MiB", "lower pageSize")
}

// rowsOf reads as s for ever.
func rowsOf(s string) io.Reader { return &forever{s: s} }

type forever struct {
	s   string
	off int
}

func (r *forever) Read(p []byte) (int, error) {
	n := copy(p, r.s[r.off:])
	r.off = (r.off + n) % len(r.s)
	return n, nil
}

func TestBulkOps(t *testing.T) {
	f := newFake(t)
	in := "{\"id\":\"a\",\"n\":1}\n\n {\"id\":2, \"n\":2} \r\n{\"n\":3,\"id\":\"c\"}"
	pass := "{\"id\":\"a\",\"n\":1}\n {\"id\":2, \"n\":2} \r\n{\"n\":3,\"id\":\"c\"}\n"
	for range 2 { // again, as a node that is started again does
		r := runES(t, "", bulkConf(f.URL, obj{"idField": "id"}), in)
		wantOK(t, r, "indexed 3 documents in 1 batch")
		wantOut(t, r, pass)
		if len(f.docs) != 3 || string(f.docs["2"]) != `{"id":2, "n":2}` {
			t.Errorf("documents %s", f.docs)
		}
	}
	if r := f.requests[0]; r.path != "/things/_bulk" || r.query != "filter_path=items.*.status,items.*.error.type" ||
		!strings.HasPrefix(r.body, "{\"index\":{\"_id\":\"a\"}}\n{\"id\":\"a\",\"n\":1}\n{\"index\":{\"_id\":\"2\"}}\n") {
		t.Errorf("request %+v", r)
	}
	// update: of what is there, then with upsert.
	r := runES(t, "", bulkConf(f.URL, obj{"op": "update", "idField": "id", "removeIdField": true}), "{\"id\":\"a\",\"m\":5}\n{\"id\":\"new\",\"m\":6}\n")
	wantFail(t, r, "line 2: HTTP 404 document_missing_exception")
	wantOut(t, r, "")
	if string(f.docs["a"]) != `{"id":"a","m":5,"n":1}` {
		t.Errorf("updated %s", f.docs["a"])
	}
	r = runES(t, "", bulkConf(f.URL, obj{"op": "update", "idField": "id", "removeIdField": true, "upsert": true, "refresh": "wait_for"}), "{\"id\":\"new\",\"m\":6}\n")
	wantOK(t, r, "updated 1 document")
	if string(f.docs["new"]) != `{"m":6}` {
		t.Errorf("upserted %s", f.docs["new"])
	}
	last := f.requests[len(f.requests)-1]
	if !strings.HasSuffix(last.query, "&refresh=wait_for") || last.body != "{\"update\":{\"_id\":\"new\",\"retry_on_conflict\":3}}\n{\"doc\":{\"m\":6},\"doc_as_upsert\":true}\n" {
		t.Errorf("request %+v", last)
	}
	// delete: also of what is not there.
	r = runES(t, "", bulkConf(f.URL, obj{"op": "delete", "idField": "id"}), "{\"id\":\"a\"}\n{\"id\":\"gone\"}\n")
	wantOK(t, r, "deleted 1 document in 1 batch, 1 were not there")
	wantOut(t, r, "{\"id\":\"a\"}\n{\"id\":\"gone\"}\n")
	if _, ok := f.docs["a"]; ok {
		t.Error("not deleted")
	}
	// Without rows nothing is sent.
	n := len(f.requests)
	wantOK(t, runES(t, "", bulkConf(f.URL, nil), "\n"), "indexed 0 documents in 0 batches")
	if len(f.requests) != n {
		t.Error("an empty request was sent")
	}
}

func TestBulkCreate(t *testing.T) {
	f := newFake(t)
	f.put("a", `{}`)
	in := "{\"id\":\"a\"}\n{\"id\":\"b\"}\n"
	wantFail(t, runES(t, "", bulkConf(f.URL, obj{"op": "create", "idField": "id"}), in), "line 1: HTTP 409 version_conflict_engine_exception")
	delete(f.docs, "b")
	r := runES(t, "", bulkConf(f.URL, obj{"op": "create", "idField": "id", "onConflict": "skip"}), in)
	wantOK(t, r, "created 1 document in 1 batch, 1 existed already")
	wantOut(t, r, in)
	// Without idField, as for a data stream.
	wantOK(t, runES(t, "", bulkConf(f.URL, obj{"op": "create"}), in), "created 2 documents")
}

func TestBulkFields(t *testing.T) {
	f := newFake(t)
	for _, c := range []struct{ field, row, id, doc string }{
		{"id", `{"id":"x"}`, "x", `{}`},
		{"id", `{"id":"x","a":1}`, "x", `{"a":1}`},
		{"id", `{ "a":1 , "id" : "x" , "b":[{"id":1}]}`, "x", `{ "a":1 , "b":[{"id":1}]}`},
		{"a.id", `{"id":1,"a":{"b":"}\"","id":7.50}}`, "7.50", `{"id":1,"a":{"b":"}\""}}`},
		{"ключ", `{"\u043a\u043b\u044e\u0447":"\u00e9\ud83d\ude00\\"}`, "é😀\\", `{}`},
	} {
		clear(f.docs)
		wantOK(t, runES(t, "", bulkConf(f.URL, obj{"idField": c.field, "removeIdField": true}), c.row))
		if len(f.docs) != 1 || string(f.docs[c.id]) != c.doc {
			t.Errorf("%s: documents %s, want %s: %s", c.row, f.docs, c.id, c.doc)
		}
	}
	wantOK(t, runES(t, "", bulkConf(f.URL, obj{"idField": "id", "routingField": "tenant.name"}), `{"id":"r","tenant":{"name":"acme"}}`))
	if f.routing["r"] != "acme" {
		t.Errorf("routing %q", f.routing["r"])
	}
	n := len(f.requests)
	for row, want := range map[string]string{
		`{"a":1}`:         "line 2: the field of idField: the row does not have it",
		`{"id":null}`:     "not a string or a number",
		`{"id":{"a":1}}`:  "not a string or a number",
		`{"id":""}`:       "empty",
		`{"id":"\ud800"}`: "half a character",
		`{"id":1,"id":2}`: "more than once",
		`{"id":"` + strings.Repeat("x", 513) + `"}`: "more than 512 bytes",
		`[1]`:               "line 2: the row is not a JSON object",
		`{"id":1`:           "line 2: the row is not a JSON object",
		`{"id":1}{}`:        "line 2: the row is not a JSON object",
		"{\"id\":\"\xff\"}": "line 2: the row is not valid UTF-8",
	} {
		r := runES(t, "", bulkConf(f.URL, obj{"idField": "id"}), "{\"id\":1}\n"+row+"\n")
		wantFail(t, r, want)
	}
	if len(f.requests) != n {
		t.Error("a batch with a bad row was sent")
	}
}

func TestBulkBatches(t *testing.T) {
	f := newFake(t)
	var in strings.Builder
	for i := range 25 {
		fmt.Fprintf(&in, "{\"id\":%d}\n", i)
	}
	r := runES(t, "", bulkConf(f.URL, obj{"idField": "id", "batchRows": 10}), in.String())
	wantOK(t, r, "25 documents in 3 batches")
	wantOut(t, r, in.String())
	f = newFake(t)
	in.Reset()
	for i := range 10 {
		fmt.Fprintf(&in, "{\"id\":%d,\"t\":%q}\n", i, strings.Repeat("x", 300))
	}
	in.WriteString(`{"id":"large","t":"` + strings.Repeat("x", 5000) + "\"}\n")
	wantOK(t, runES(t, "", bulkConf(f.URL, obj{"idField": "id", "batchBytes": 1000}), in.String()), "11 documents")
	for _, r := range f.requests {
		if len(r.body) > 1000 && !strings.Contains(r.body, "large") || strings.Contains(r.body, "large") && strings.Count(r.body, "\n") != 2 {
			t.Errorf("a request of %d bytes", len(r.body))
		}
	}
	wantFail(t, runCtx(t, t.Context(), "", bulkConf(f.URL, nil), rowsOf(strings.Repeat("x", 1<<16))), "line 1: the row is more than 16 MiB")
}

func TestBulkRefused(t *testing.T) {
	f := newFake(t)
	in := "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n"
	f.item = func(_, id string) (int, string) {
		if id != "1" {
			return 400, "mapper_parsing_exception"
		}
		return 0, ""
	}
	r := runES(t, "", bulkConf(f.URL, obj{"idField": "id", "batchRows": 1}), in)
	wantFail(t, r, "refused the document of line 2: HTTP 400 mapper_parsing_exception", "indexed 1 document in 1 batch before it")
	wantOut(t, r, "{\"id\":1}\n")
	r = runES(t, "", bulkConf(f.URL, obj{"idField": "id", "onError": "skip"}), in)
	wantOK(t, r, "indexed 1 document", "2 refused and skipped (the first: line 2: HTTP 400 mapper_parsing_exception)")
	wantOut(t, r, "{\"id\":1}\n")
	// What is no fault of a document is not skipped.
	for status, kind := range map[int]string{403: "security_exception", 404: "index_not_found_exception", 500: "x", 503: "unavailable_shards_exception", 400: "illegal_argument_exception"} {
		f.item = func(string, string) (int, string) { return status, kind }
		wantFail(t, runES(t, "", bulkConf(f.URL, obj{"idField": "id", "onError": "skip"}), in), fmt.Sprintf("line 1: HTTP %d %s", status, kind))
	}
	// A text that quotes the documents is not logged.
	f.hook = func(w http.ResponseWriter, _ *http.Request) { refuse(w, 400, "illegal_argument_exception", "DOC-1") }
	wantFail(t, runES(t, "", bulkConf(f.URL, obj{"onError": "skip"}), in), "the batch of lines 1 to 3: HTTP 400 illegal_argument_exception")
	f.hook = func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{"items":[{"index":{"status":201}}]}`) }
	wantFail(t, runES(t, "", bulkConf(f.URL, nil), in), "not one of a bulk request", "may have been written")
}

func TestBulkBusy(t *testing.T) {
	in := "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n"
	// The whole request.
	for _, status := range []int{429, 503} {
		f := newFake(t)
		var n atomic.Int32
		f.hook = func(w http.ResponseWriter, _ *http.Request) {
			if n.Add(1) < 3 {
				refuse(w, status, "busy", "later")
			}
		}
		wantOK(t, runES(t, "", bulkConf(f.URL, obj{"idField": "id"}), in), "3 documents in 1 batch")
		if n.Load() != 3 || len(f.docs) != 3 {
			t.Errorf("%d tries, %d documents", n.Load(), len(f.docs))
		}
		n.Store(-100)
		wantFail(t, runES(t, "", bulkConf(f.URL, obj{"idField": "id"}), in), "tried 6 times")
	}
	// Single documents: only those are sent again.
	f := newFake(t)
	tries := map[string]int{}
	f.item = func(_, id string) (int, string) {
		if tries[id]++; id == "2" && tries[id] < 4 {
			return 429, "es_rejected_execution_exception"
		}
		return 0, ""
	}
	r := runES(t, "", bulkConf(f.URL, obj{"idField": "id"}), in)
	wantOK(t, r, "indexed 3 documents in 1 batch")
	wantOut(t, r, in)
	if tries["1"] != 1 || tries["2"] != 4 || tries["3"] != 1 {
		t.Errorf("tries %v", tries)
	}
	f.item = func(string, string) (int, string) { return 429, "es_rejected_execution_exception" }
	wantFail(t, runES(t, "", bulkConf(f.URL, obj{"onError": "skip"}), in), "line 1: the server is too busy", "tried 6 times")
	// Another refusal is final.
	for _, status := range []int{400, 401, 403, 404, 413, 500} {
		f := newFake(t)
		f.hook = func(w http.ResponseWriter, _ *http.Request) { refuse(w, status, "no", "") }
		wantFail(t, runES(t, "", bulkConf(f.URL, obj{"idField": "id"}), in), fmt.Sprintf("HTTP %d no", status))
		if len(f.requests) != 1 {
			t.Errorf("%d: %d tries", status, len(f.requests))
		}
	}
}

// A batch whose answer is lost is sent again only where that doubles nothing.
func TestBulkAnswerLost(t *testing.T) {
	for _, c := range []struct {
		conf obj
		code int
	}{
		{obj{"idField": "id"}, 0},
		{obj{}, 1},
		{obj{"op": "create", "idField": "id"}, 1},
		{obj{"op": "create", "idField": "id", "onConflict": "skip"}, 0},
	} {
		f := newFake(t)
		var n atomic.Int32
		f.hook = func(w http.ResponseWriter, _ *http.Request) {
			if n.Add(1) == 2 {
				panic(http.ErrAbortHandler)
			}
		}
		c.conf["batchRows"] = 1
		r := runES(t, "", bulkConf(f.URL, c.conf), "{\"id\":1}\n{\"id\":2}\n")
		if r.code != c.code || c.code == 0 && len(f.docs) != 2 || c.code == 1 && !strings.Contains(r.err, "line 2") {
			t.Errorf("%v: exit %d, %d documents: %s", c.conf, r.code, len(f.docs), r.err)
		}
		if c.code == 1 {
			wantLog(t, r, "it may have been written")
		}
	}
}

func TestLogin(t *testing.T) {
	f := newFake(t).fill(1)
	plain := obj{"credential": "es", "allowPlaintextAuth": true}
	login := map[string]string{"username": user + "\n", "password": pass, "hosts": "other:9200,\n" + f.Listener.Addr().String(), "allowPlaintext": "true"}
	wantOK(t, runES(t, creds(t, login), searchConf(f.URL, plain), ""))
	wantOK(t, runES(t, creds(t, map[string]string{"apiKey": apiKey, "hosts": f.Listener.Addr().String(), "allowPlaintext": "true\n"}), searchConf(f.URL, plain), ""))
	basic := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	for i, want := range []string{basic, basic, "ApiKey " + apiKey, "ApiKey " + apiKey} { // each search and its closing
		if f.requests[i].auth != want {
			t.Errorf("request %d has another login", i)
		}
	}
	// Any host, with a warning.
	r := runES(t, creds(t, map[string]string{"apiKey": apiKey, "hosts": "*", "allowPlaintext": "true"}), searchConf(f.URL, plain), "")
	if r.code != 0 || !strings.Contains(r.err, "WARNING") {
		t.Errorf("%+v", r)
	}
	// The server's words about a login do not show it.
	f.hook = func(w http.ResponseWriter, r *http.Request) {
		refuse(w, 401, "security_exception", "unable to authenticate "+r.Header.Get("Authorization")+" SENTINEL-api-key")
	}
	wantFail(t, runES(t, creds(t, map[string]string{"apiKey": apiKey, "hosts": f.Listener.Addr().String(), "allowPlaintext": "true\n"}), searchConf(f.URL, plain), ""),
		"HTTP 401 security_exception: unable to authenticate", "ApiKey *** ***", "refuses the credential's login")
}

func TestLoginRefused(t *testing.T) {
	f := newFake(t).fill(1)
	here := f.Listener.Addr().String()
	for name, c := range map[string]struct {
		keys map[string]string
		conf obj
		want string
	}{
		"no hosts":              {map[string]string{"username": user, "password": pass}, nil, "no key hosts"},
		"no hosts, key":         {map[string]string{"apiKey": apiKey}, nil, "no key hosts"},
		"other host":            {map[string]string{"apiKey": apiKey, "hosts": "search.example.com:9200"}, nil, "is not one of those the credential es is for"},
		"other port":            {map[string]string{"apiKey": apiKey, "hosts": "127.0.0.1:1"}, nil, "is not one of those"},
		"no port":               {map[string]string{"apiKey": apiKey, "hosts": "127.0.0.1"}, nil, "not a list of host:port"},
		"empty hosts":           {map[string]string{"apiKey": apiKey, "hosts": "\n"}, nil, "hosts is empty"},
		"plaintext, config":     {map[string]string{"apiKey": apiKey, "hosts": here}, nil, "key allowPlaintext to true"},
		"plaintext, not true":   {map[string]string{"apiKey": apiKey, "hosts": here, "allowPlaintext": "yes"}, nil, "key allowPlaintext to true"},
		"plaintext, credential": {map[string]string{"apiKey": apiKey, "hosts": here, "allowPlaintext": "true"}, obj{"allowPlaintextAuth": false}, "allowPlaintextAuth: true"},
		"ca over http":          {map[string]string{"ca": "x"}, nil, "the key ca, which is for https://"},
		"no username":           {map[string]string{"password": pass, "hosts": here}, nil, "needs both"},
		"both":                  {map[string]string{"username": user, "password": pass, "apiKey": apiKey, "hosts": here}, nil, "one or the other"},
		"colon":                 {map[string]string{"username": "a:b", "password": pass, "hosts": here}, nil, "colon"},
		"key as id:key":         {map[string]string{"apiKey": "id:SENTINEL-api-key", "hosts": here}, nil, "encoded"},
		"two lines":             {map[string]string{"apiKey": "a\nb", "hosts": here}, nil, "more than one line"},
		"no such":               {nil, nil, "has none of the keys"},
		"bad ca":                {map[string]string{"ca": "x"}, obj{"url": "https://" + here}, "PEM"},
	} {
		t.Run(name, func(t *testing.T) {
			conf := obj{"credential": "es", "allowPlaintextAuth": true}
			for k, v := range c.conf {
				conf[k] = v
			}
			wantFail(t, runES(t, creds(t, c.keys), searchConf(f.URL, conf), ""), c.want)
		})
	}
	if len(f.requests) != 0 {
		t.Error("the server was asked")
	}
}

func TestRedirect(t *testing.T) {
	other := newFake(t).fill(1)
	f := newFake(t)
	for _, status := range []int{301, 302, 307, 308} {
		f.hook = func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, other.URL+r.URL.Path+"?"+r.URL.RawQuery, status)
		}
		dir := creds(t, map[string]string{"apiKey": apiKey, "hosts": f.Listener.Addr().String(), "allowPlaintext": "true"})
		conf := obj{"credential": "es", "allowPlaintextAuth": true}
		wantFail(t, runES(t, dir, searchConf(f.URL, conf), ""), "redirect")
		wantFail(t, runES(t, dir, bulkConf(f.URL, conf), "{}\n"), "redirect")
	}
	if len(other.requests) != 0 {
		t.Error("a redirect was followed")
	}
}

func TestTLS(t *testing.T) {
	f := unstarted().fill(1)
	f.Server = httptest.NewTLSServer(f)
	defer f.Close()
	f.Config.ErrorLog = nil
	wantFail(t, runES(t, "", searchConf(f.URL, nil), ""), "certificate")
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.Certificate().Raw}))
	dir := creds(t, map[string]string{"ca": ca, "username": user, "password": pass, "hosts": f.Listener.Addr().String()})
	wantOK(t, runES(t, dir, searchConf(f.URL, obj{"credential": "es"}), ""))
	// Without a login it needs no hosts.
	wantOK(t, runES(t, creds(t, map[string]string{"ca": ca}), searchConf(f.URL, obj{"credential": "es"}), ""))
	wantFail(t, runES(t, creds(t, map[string]string{"ca": ca + "-----BEGIN"}), searchConf(f.URL, obj{"credential": "es"}), ""), "PEM")
}

func TestStop(t *testing.T) {
	for name, conf := range map[string]func(string) string{
		"next page": func(u string) string { return searchConf(u, obj{"pageSize": 10}) },
		"bulk":      func(u string) string { return bulkConf(u, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t).fill(25)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			f.hook = func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && !strings.HasSuffix(r.URL.Path, "/_search") {
					stop()
					select {
					case <-r.Context().Done():
					case <-time.After(5 * time.Second):
					}
					w.WriteHeader(500)
				}
			}
			start := time.Now()
			r := runCtx(t, ctx, "", conf(f.URL), strings.NewReader("{}\n"))
			if r.code != 0 || time.Since(start) > 3*time.Second || f.open() != 0 {
				t.Errorf("exit %d after %v, %d scrolls open: %s", r.code, time.Since(start), f.open(), r.err)
			}
		})
	}
	// While the input pauses.
	f := newFake(t)
	ctx, stop := context.WithCancel(t.Context())
	in, out := io.Pipe()
	defer out.Close()
	time.AfterFunc(20*time.Millisecond, stop)
	if r := runCtx(t, ctx, "", bulkConf(f.URL, nil), in); r.code != 0 || len(f.requests) != 0 {
		t.Errorf("%+v", r)
	}
}

func TestTimeouts(t *testing.T) {
	silent := rilltest.Silent(t)
	wantFail(t, runES(t, "", searchConf("http://"+silent, obj{"requestTimeoutMs": 50}), ""), "requestTimeoutMs")
	wantFail(t, runES(t, "", bulkConf("http://"+silent, obj{"requestTimeoutMs": 50}), "{}"), "requestTimeoutMs", "may have been written")
	wantFail(t, runES(t, "", bulkConf("http://"+silent, obj{"timeoutMs": 50}), "{}"), "more than 50 ms (timeoutMs)")
	wantFail(t, runES(t, "", searchConf("http://127.0.0.1:1", nil), ""), "refused")
}

func TestConfig(t *testing.T) {
	base := obj{"mode": "search", "url": "https://h:9200", "index": "i"}
	for _, c := range []struct {
		conf obj
		want string
	}{
		{obj{"mode": ""}, "mode is required"},
		{obj{"mode": "copy"}, "not search or bulk"},
		{obj{"url": ""}, "url is required"},
		{obj{"url": "h:9200"}, "not an https"},
		{obj{"url": "ftp://h"}, "not an https"},
		{obj{"url": "https://u:SENTINEL@h"}, "holds a login"},
		{obj{"url": "https://h?a=SENTINEL"}, "query"},
		{obj{"url": "https://h#"}, "fragment"},
		{obj{"url": "https://"}, "no host name"},
		{obj{"url": "https://h:0"}, "no host name"},
		{obj{"url": "https://h/a/../b"}, "a step . or .."},
		{obj{"url": "https://h/a%2fb"}, "the path of url"},
		{obj{"index": ""}, "index is required"},
		{obj{"index": "a/_doc"}, "not an index name"},
		{obj{"index": "a?x"}, "not an index name"},
		{obj{"index": "a%2f"}, "not an index name"},
		{obj{"index": "_all"}, "not an index name"},
		{obj{"index": ".."}, "not an index name"},
		{obj{"index": "a,.."}, "not an index name"},
		{obj{"index": "a, b"}, "not an index name"},
		{obj{"index": "-a"}, "leave out"},
		{obj{"index": strings.Repeat("a,", 1500) + "a"}, "2000 characters"},
		{obj{"mode": "bulk", "index": "a,b"}, "not the name of one index"},
		{obj{"mode": "bulk", "index": "a*"}, "not the name of one index"},
		{obj{"mode": "bulk", "index": "_bulk"}, "not the name of one index"},
		{obj{"credential": "../x"}, "not a credential name"},
		{obj{"pageSize": 10001}, "pageSize"},
		{obj{"maxRows": -1}, "maxRows"},
		{obj{"query": []int{1}}, "query is not an object"},
		{obj{"sort": "a"}, "sort is not a list"},
		{obj{"source": []string{""}}, "source[0]"},
		{obj{"idField": "a"}, "idField is for mode bulk"},
		{obj{"refresh": "wait_for"}, "refresh is for mode bulk"},
		{obj{"mode": "bulk", "limit": 1}, "limit is for mode search"},
		{obj{"mode": "bulk", "op": "upsert"}, "not index, create"},
		{obj{"mode": "bulk", "op": "delete"}, "idField is required"},
		{obj{"mode": "bulk", "op": "update"}, "idField is required"},
		{obj{"mode": "bulk", "op": "delete", "idField": "a", "removeIdField": true}, "removeIdField"},
		{obj{"mode": "bulk", "removeIdField": true}, "removeIdField needs"},
		{obj{"mode": "bulk", "idField": "a..b"}, "empty step"},
		{obj{"mode": "bulk", "idField": "a", "upsert": true}, "upsert is for"},
		{obj{"mode": "bulk", "idField": "a", "onConflict": "skip"}, "for op create"},
		{obj{"mode": "bulk", "op": "create", "onConflict": "skip"}, "needs idField"},
		{obj{"mode": "bulk", "onError": "ignore"}, "onError"},
		{obj{"mode": "bulk", "refresh": true}, "refresh is not"},
		{obj{"mode": "bulk", "batchBytes": 33 << 20}, "batchBytes"},
		{obj{"insecure": true}, "unknown field"},
	} {
		conf := obj{}
		for k, v := range base {
			conf[k] = v
		}
		wantFail(t, runES(t, "", with(conf, c.conf), ""), c.want)
	}
	for url, want := range map[string]string{
		"https://Search.example.com./": "https://search.example.com:443",
		"http://h/es":                  "http://h:80/es",
		"https://[::1]:9200":           "https://[::1]:9200",
	} {
		c := config{Mode: modeSearch, URL: url, Index: "i"}
		must(t, c.check())
		if c.base != want {
			t.Errorf("%s: %s, want %s", url, c.base, want)
		}
	}
}

func FuzzFind(f *testing.F) {
	for _, s := range []string{`{"a":{"b":1}}`, `{ "a" : { "x":"\"}" , "b":[{}] } , "c":1}`, `{"a":{"b":1,"b":2}}`, `{"a":[1]}`, `{}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, row []byte) {
		row = bytes.TrimSpace(row)
		if len(row) == 0 || row[0] != '{' || !json.Valid(row) {
			return
		}
		value, from, to, err := find(row, []string{"a", "b"})
		if err != nil {
			return
		}
		var m map[string]map[string]json.RawMessage
		if json.Unmarshal(row, &m) == nil && string(m["a"]["b"]) != string(value) && m["a"]["b"] != nil {
			t.Errorf("%s: %s, want %s", row, value, m["a"]["b"])
		}
		if rest := string(row[:from]) + string(row[to:]); !json.Valid([]byte(rest)) {
			t.Errorf("%s without the field: %s", row, rest)
		}
	})
}

// The environment, which the author of a Pipeline sets, cannot name an
// authority to trust. (macOS does not read these variables, so the test looks
// at them and not at a connection.)
func TestEnvironmentCannotChooseAuthorities(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "/x")
	t.Setenv("SSL_CERT_DIR", "/x")
	runES(t, "", `{}`, "")
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
