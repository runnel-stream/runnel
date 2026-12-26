package main

import (
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// maxPeak is what the heap may grow by, garbage included, whatever the input
// and the server's answers.
const maxPeak = 256 << 20

// The caps hold for the memory taken, not only for what comes out.
func TestMemoryBounded(t *testing.T) {
	const mib = 1 << 20
	repeat := func(s string, bytes int) io.Reader { // s many times, in large reads
		return io.LimitReader(rowsOf(strings.Repeat(s, 1+4096/len(s))), int64(bytes/len(s)*len(s)))
	}
	page := func(hits func() io.Reader) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if r.Method == http.MethodPost {
				fmt.Fprint(w, `{"_scroll_id":"s","hits":{"total":{"value":1,"relation":"eq"},"hits":[`)
				_, _ = io.Copy(w, hits())
				fmt.Fprint(w, `]}}`)
			}
		}
	}
	search := func(more obj) func(string) string { return func(u string) string { return searchConf(u, more) } }
	bulk := func(more obj) func(string) string { return func(u string) string { return bulkConf(u, more) } }
	none := func() io.Reader { return strings.NewReader("") }
	accept := func(items int) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			fmt.Fprint(w, `{"items":[{"index":{"status":201}}`+strings.Repeat(`,{"index":{"status":201}}`, items-1)+`]}`)
		}
	}
	for name, c := range map[string]struct {
		conf   func(string) string
		in     func() io.Reader
		server http.HandlerFunc
		want   string // of the failure; "": none
	}{
		"small values in a hit": {search(obj{"flatten": true}), none, page(func() io.Reader {
			return io.MultiReader(strings.NewReader(`{"_index":"i","_id":"1","_source":{"a":[1`), repeat(`,{"a":1}`, 30*mib), strings.NewReader(`]}}`))
		}), ""},
		"small fields in a hit": {search(obj{"flatten": true}), none, page(func() io.Reader {
			return io.MultiReader(strings.NewReader(`{"_index":"i","_id":"1","_source":{"b":1`), repeat(`,"a":1`, 30*mib), strings.NewReader(`}}`))
		}), ""},
		"a long scroll id": {search(nil), none, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.Copy(w, io.MultiReader(strings.NewReader(`{"_scroll_id":"`), repeat(`\u0061`, 60*mib), strings.NewReader(`","hits":{}}`)))
		}, "not one of a search"},
		"a long failure": {search(nil), none, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.Copy(w, io.MultiReader(strings.NewReader(`{"_shards":{"failed":1,"failures":[{"reason":{"type":"`), repeat("a", 30*mib), strings.NewReader(`","reason":"`), repeat("<", 30*mib), strings.NewReader(`"}}]}}`)))
		}, "1 shard failed"},
		"many failures": {search(nil), none, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.Copy(w, io.MultiReader(strings.NewReader(`{"_shards":{"failed":1,"failures":[{}`), repeat(`,{}`, 60*mib), strings.NewReader(`]}}`)))
		}, "1 shard failed"},
		"a long name and count": {search(nil), none, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.Copy(w, io.MultiReader(strings.NewReader(`{"\n`), repeat("a", 30*mib), strings.NewReader(`":1,"_shards":{"failed":1`), repeat("1", 30*mib), strings.NewReader(`}}`)))
		}, "not one of a search"},
		"many fields in an update": {bulk(obj{"op": "update", "idField": "id"}), func() io.Reader {
			var b strings.Builder
			b.WriteString(`{"id":1`)
			for i := 0; b.Len() < 15*mib; i++ {
				fmt.Fprintf(&b, `,"%x":1`, i)
			}
			return strings.NewReader(b.String() + "}")
		}, accept(1), ""},
		"an answer without end": {search(nil), none, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.Copy(w, repeat("[", 500*mib))
		}, "more than 64 MiB"},
		"an error without end": {search(nil), none, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(400)
			_, _ = io.Copy(w, repeat("x", 500*mib))
		}, "HTTP 400"},
		"items without end": {bulk(nil), func() io.Reader { return strings.NewReader("{}") }, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.Copy(w, repeat("{},", 500*mib))
		}, "the answer is more than"},
		"small values in a row": {bulk(obj{"idField": "id", "removeIdField": true}), func() io.Reader {
			return io.MultiReader(strings.NewReader(`{"id":1,"a":[1`), repeat(`,{"a":1}`, 15*mib), strings.NewReader(`]}`))
		}, accept(1), ""},
		"a row without end": {bulk(nil), func() io.Reader { return repeat("x", 500*mib) }, accept(1), "more than 16 MiB"},
		"large batches":     {bulk(obj{"batchBytes": 32 * mib}), func() io.Reader { return repeat(`{"a":"`+strings.Repeat("x", 4*mib-9)+"\"}\n", 140*mib) }, accept(7), ""},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			f.Config.Handler = c.server
			o := options{configPath: rilltest.Config(t, c.conf(f.URL)), retryWait: time.Millisecond}
			var m runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&m)
			before, peak := m.HeapAlloc, uint64(0)
			stop, done := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(done)
				var m runtime.MemStats
				for {
					runtime.ReadMemStats(&m)
					peak = max(peak, m.HeapAlloc)
					select {
					case <-stop:
						return
					case <-time.After(time.Millisecond):
					}
				}
			}()
			var errb rilltest.Buffer
			code := run(t.Context(), o, c.in(), io.Discard, &errb)
			close(stop)
			<-done
			grown := uint64(0)
			if peak > before {
				grown = peak - before
			}
			t.Logf("peak heap %d MiB", grown/mib)
			if grown > maxPeak {
				t.Errorf("the heap grew by %d MiB, want at most %d", grown/mib, maxPeak/mib)
			}
			if (code == 0) != (c.want == "") || !strings.Contains(errb.String(), c.want) {
				t.Errorf("exit %d: %s", code, errb.String())
			}
		})
	}
}

// Only what is a document's own fault is skipped (H1), and what exists
// already is for onConflict (M2).
func TestSkipOnlyDocumentFaults(t *testing.T) {
	const in = "{\"id\":1}\n{\"id\":2}\n"
	f := newFake(t)
	for kind, code := range map[string]int{
		"mapper_parsing_exception": 0, "document_parsing_exception": 0, "strict_dynamic_mapping_exception": 0, "document_missing_exception": 0, "version_conflict_engine_exception": 0,
		"invalid_index_name_exception": 1, "illegal_argument_exception": 1, "validation_exception": 1, "index_closed_exception": 1, "DOC-text with spaces": 1,
	} {
		f.item = func(string, string) (int, string) { return 400, kind }
		if r := runES(t, "", bulkConf(f.URL, obj{"idField": "id", "onError": "skip"}), in); r.code != code || r.out != "" {
			t.Errorf("%s: %+v", kind, r)
		}
	}
	f.item = nil
	f.put("2", `{}`)
	r := runES(t, "", bulkConf(f.URL, obj{"op": "create", "idField": "id", "onError": "skip"}), in)
	wantFail(t, r, "line 2: HTTP 409")
	wantOut(t, r, "")
	wantOK(t, runES(t, "", bulkConf(f.URL, obj{"op": "create", "idField": "id", "onError": "skip", "onConflict": "skip"}), in), "2 existed already")
}

// A proxy's 503 may come after the server had the request (M1).
func TestUnavailableNotRepeated(t *testing.T) {
	for _, c := range []struct{ status, tries int }{{503, 1}, {502, 1}, {429, 6}} {
		f := newFake(t)
		f.hook = func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(c.status)
			fmt.Fprint(w, "upstream DOC-text")
		}
		r := runES(t, "", bulkConf(f.URL, nil), "{}")
		wantFail(t, r, fmt.Sprintf("HTTP %d", c.status))
		if len(f.requests) != c.tries || strings.Contains(r.err, "may have been written") != (c.status != 429) {
			t.Errorf("%d: %d tries: %s", c.status, len(f.requests), r.err)
		}
	}
	// The words of a refusal are not logged, whatever its status.
	for _, status := range []int{400, 403, 413, 429, 500, 503} {
		f := newFake(t)
		f.hook = func(w http.ResponseWriter, _ *http.Request) { refuse(w, status, "a_type", "DOC-text") }
		wantFail(t, runES(t, "", bulkConf(f.URL, nil), "{}"), fmt.Sprintf("HTTP %d a_type", status))
	}
}

func TestScrollKept(t *testing.T) {
	f := newFake(t).fill(3)
	f.hook = func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/scroll") {
			refuse(w, 404, scrollGone, "No search context found")
		}
	}
	wantFail(t, runES(t, "", searchConf(f.URL, obj{"pageSize": 1, "scrollKeepAliveMinutes": 9}), ""), "HTTP 404 search_context_missing_exception", "lower pageSize or raise scrollKeepAliveMinutes")
	if f.requests[0].query != "scroll=9m" || !strings.Contains(f.requests[1].body, `"scroll":"9m"`) {
		t.Errorf("requests %+v", f.requests[:2])
	}
	for _, n := range []int{-1, 61} {
		wantFail(t, runES(t, "", searchConf(f.URL, obj{"scrollKeepAliveMinutes": n}), ""), "scrollKeepAliveMinutes")
	}
}

func TestMoreHitsThanTotal(t *testing.T) {
	f := newFake(t)
	f.hook = func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			hit := `{"_index":"i","_id":"1","_source":{}}`
			fmt.Fprint(w, `{"_scroll_id":"s","hits":{"total":{"value":1,"relation":"eq"},"hits":[`+hit+`,`+hit+`]}}`)
		}
	}
	r := runES(t, "", searchConf(f.URL, nil), "")
	wantFail(t, r, "more than the 1 hit it found")
	wantOut(t, r, "")
	wantOK(t, runES(t, "", searchConf(f.URL, obj{"limit": 2}), ""))
}

// The scroll of a first page that is too large, or not whole, is closed.
func TestScrollOfPartialPageClosed(t *testing.T) {
	for name, length := range map[string]int64{"too large": maxPage, "cut off": 1 << 20} {
		f := newFake(t)
		f.hook = func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				fmt.Fprint(w, `{"_scroll_id":"abc==","hits":"`)
				_, _ = io.Copy(w, io.LimitReader(rowsOf(strings.Repeat("x", 1<<16)), length))
				if name == "cut off" {
					panic(http.ErrAbortHandler)
				}
			}
		}
		wantFail(t, runES(t, "", searchConf(f.URL, nil), ""), "the search")
		if last := f.requests[len(f.requests)-1]; last.method != "DELETE" || last.body != `{"scroll_id":["abc=="]}` {
			t.Errorf("%s: the last request is %s %s", name, last.method, last.body)
		}
	}
}

func TestUpdateRepeatedField(t *testing.T) {
	f := newFake(t)
	const in = "{\"id\":1,\"a\":{\"b\":1}}\n{\"id\":2,\"a\":1,\"\\u0061\":2}\n"
	conf := obj{"op": "update", "idField": "id", "upsert": true}
	wantFail(t, runES(t, "", bulkConf(f.URL, conf), in), "line 2: the row has a field more than once")
	conf["onError"] = "skip"
	r := runES(t, "", bulkConf(f.URL, conf), in)
	wantOK(t, r, "updated 1 document", "1 refused and skipped (the first: line 2: the row has a field more than once)")
	wantOut(t, r, "{\"id\":1,\"a\":{\"b\":1}}\n")
}

// Common words are not taken out of the log, which would show what they are.
func TestShortSecrets(t *testing.T) {
	f := newFake(t).fill(4)
	keys := map[string]string{"username": "document", "password": "4", "hosts": f.Listener.Addr().String(), "allowPlaintext": "true"}
	conf := searchConf(f.URL, obj{"credential": "es", "allowPlaintextAuth": true})
	r := runES(t, creds(t, keys), conf, "")
	if r.code != 0 || !strings.Contains(r.err, "read 4 documents") || !strings.Contains(r.err, "WARNING: the password of the credential es has fewer than 6 characters") {
		t.Errorf("%+v", r)
	}
	keys["password"] = "long-enough"
	f.hook = func(w http.ResponseWriter, _ *http.Request) { refuse(w, 403, "x", "no long-enough") }
	wantFail(t, runES(t, creds(t, keys), conf, ""), "HTTP 403 x: no ***")
}

func TestMessages(t *testing.T) {
	// The closing of a scroll has a time of its own.
	f := newFake(t).fill(1)
	f.hook = func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			select {
			case <-r.Context().Done():
			case <-time.After(clearWait + 2*time.Second):
			}
			w.WriteHeader(500)
		}
	}
	r := runES(t, "", searchConf(f.URL, nil), "")
	if r.code != 0 || !strings.Contains(r.err, "closing the scroll: no answer within 3s; the server closes it by itself after 5 minutes") {
		t.Errorf("%+v", r)
	}
	// Without a connection nothing was written: here the TLS handshake gets
	// no answer.
	r = runES(t, "", bulkConf("https://"+rilltest.Silent(t), obj{"requestTimeoutMs": 50}), "{}")
	wantFail(t, r, "no connection to the server within 50ms (requestTimeoutMs)")
	if strings.Contains(r.err, "written") {
		t.Errorf("log %s", r.err)
	}
	// Answers that cannot be read, or are too large.
	for body, want := range map[string]string{"<html>": "is not JSON", strings.Repeat("x", 80<<10): "more than 65 KiB"} {
		f.hook = func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) }
		wantFail(t, runES(t, "", bulkConf(f.URL, nil), "{}"), want, "it may have been written")
	}
}
