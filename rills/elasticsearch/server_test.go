package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fakeES is a server with one index, whose documents keep their order.
type fakeES struct {
	*httptest.Server
	mu       sync.Mutex
	ids      []string
	docs     map[string]json.RawMessage
	routing  map[string]string
	scrolls  map[string]*fakeScroll
	made     int                                           // scrolls ever made, and _ids given out
	requests []seen                                        // every request
	hook     http.HandlerFunc                              // when set, sees a request first
	item     func(op, id string) (status int, kind string) // when set, may refuse an item: 0 does not
}

type fakeScroll struct {
	ids  []string
	size int
}

type seen struct{ method, path, query, auth, body string }

func newFake(t *testing.T) *fakeES {
	f := unstarted()
	f.Server = httptest.NewServer(f)
	t.Cleanup(f.Close)
	return f
}

func unstarted() *fakeES {
	return &fakeES{docs: map[string]json.RawMessage{}, routing: map[string]string{}, scrolls: map[string]*fakeScroll{}}
}

func (f *fakeES) put(id, doc string) {
	if _, ok := f.docs[id]; !ok {
		f.ids = append(f.ids, id)
	}
	f.docs[id] = json.RawMessage(doc)
}

// fill puts n documents {"n":0}, {"n":1}, ...
func (f *fakeES) fill(n int) *fakeES {
	for i := range n {
		f.put(fmt.Sprintf("d%d", i), fmt.Sprintf(`{"n":%d}`, i))
	}
	return f
}

// taken marks a request as answered by the hook.
type taken struct {
	http.ResponseWriter
	done bool
}

func (w *taken) WriteHeader(code int)        { w.done = true; w.ResponseWriter.WriteHeader(code) }
func (w *taken) Write(p []byte) (int, error) { w.done = true; return w.ResponseWriter.Write(p) }

func (f *fakeES) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.requests = append(f.requests, seen{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Authorization"), string(body)})
	hook := f.hook
	f.mu.Unlock()
	if hook != nil {
		r.Body = io.NopCloser(bytes.NewReader(body))
		tw := &taken{ResponseWriter: w}
		if hook(tw, r); tw.done {
			return
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	var in struct {
		Size           int            `json:"size"`
		Query          map[string]any `json:"query"`
		TrackTotalHits bool           `json:"track_total_hits"`
		Scroll         string         `json:"scroll"`
		ScrollID       any            `json:"scroll_id"`
	}
	switch path := strings.TrimPrefix(r.URL.Path, "/base"); {
	case strings.HasSuffix(path, "/_bulk") && r.Method == http.MethodPost:
		f.bulk(w, r.URL.Query(), body)
	case path == "/_search/scroll" && r.Method == http.MethodDelete:
		_ = json.Unmarshal(body, &in)
		for _, id := range in.ScrollID.([]any) {
			delete(f.scrolls, id.(string))
		}
		fmt.Fprint(w, `{"succeeded":true,"num_freed":1}`)
	case path == "/_search/scroll" && r.Method == http.MethodPost:
		_ = json.Unmarshal(body, &in)
		id, _ := in.ScrollID.(string)
		if f.scrolls[id] == nil || in.Scroll == "" {
			refuse(w, 404, "search_context_missing_exception", "No search context found")
			return
		}
		f.page(w, id)
	case strings.HasSuffix(path, "/_search") && r.Method == http.MethodPost:
		if err := json.Unmarshal(body, &in); err != nil || in.Size < 1 || in.Query == nil || !in.TrackTotalHits || r.URL.Query().Get("scroll") == "" {
			refuse(w, 400, "parsing_exception", "bad search")
			return
		}
		f.made++
		id := "scroll-" + strconv.Itoa(f.made)
		f.scrolls[id] = &fakeScroll{ids: append([]string{}, f.ids...), size: in.Size}
		f.page(w, id)
	default:
		refuse(w, 405, "", "no such endpoint "+r.Method+" "+path)
	}
}

func refuse(w http.ResponseWriter, status int, kind, reason string) {
	w.WriteHeader(status)
	b, _ := json.Marshal(obj{"error": obj{"type": kind, "reason": reason, "root_cause": []obj{{"type": kind, "reason": reason}}}, "status": status})
	_, _ = w.Write(b)
}

func (f *fakeES) page(w http.ResponseWriter, id string) {
	s := f.scrolls[id]
	n := min(s.size, len(s.ids))
	var hits []string
	for _, d := range s.ids[:n] {
		hits = append(hits, fmt.Sprintf(`{"_index":"things","_id":%q,"_score":null,"_source":%s,"sort":[1]}`, d, f.docs[d]))
	}
	total := len(f.ids)
	s.ids = s.ids[n:]
	fmt.Fprintf(w, `{"_scroll_id":%q,"took":1,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":%d,"relation":"eq"},"max_score":null,"hits":[%s]}}`,
		id, total, strings.Join(hits, ","))
}

func (f *fakeES) bulk(w http.ResponseWriter, query url.Values, body []byte) {
	if !bytes.HasSuffix(body, []byte("\n")) {
		refuse(w, 400, "illegal_argument_exception", "The bulk request must be terminated by a newline [\\n]")
		return
	}
	text := strings.Split(strings.TrimSuffix(string(body), "\n"), "\n")
	var items []string
	for i := 0; i < len(text); i++ {
		var action map[string]struct {
			ID      string `json:"_id"`
			Routing string `json:"routing"`
		}
		if err := json.Unmarshal([]byte(text[i]), &action); err != nil || len(action) != 1 {
			refuse(w, 400, "illegal_argument_exception", "Malformed action/metadata line ["+text[i]+"]")
			return
		}
		for op, meta := range action {
			var doc string
			if op != opDelete {
				i++
				doc = text[i]
			}
			if meta.ID == "" {
				f.made++
				meta.ID = "auto-" + strconv.Itoa(f.made)
			}
			status, kind := 0, ""
			if f.item != nil {
				status, kind = f.item(op, meta.ID)
			}
			if status == 0 {
				status, kind = f.apply(op, meta.ID, doc)
				f.routing[meta.ID] = meta.Routing
			}
			if kind == "" {
				items = append(items, fmt.Sprintf(`{%q:{"status":%d}}`, op, status))
			} else {
				items = append(items, fmt.Sprintf(`{%q:{"status":%d,"error":{"type":%q,"reason":"DOC-REASON"}}}`, op, status, kind))
			}
		}
	}
	fmt.Fprintf(w, `{"items":[%s]}`, strings.Join(items, ","))
}

func (f *fakeES) apply(op, id, doc string) (int, string) {
	old, exists := f.docs[id]
	switch op {
	case opIndex, opCreate:
		if op == opCreate && exists {
			return 409, "version_conflict_engine_exception"
		}
		f.put(id, doc)
		if exists {
			return 200, ""
		}
		return 201, ""
	case opUpdate:
		var u struct {
			Doc    map[string]any `json:"doc"`
			Upsert bool           `json:"doc_as_upsert"`
		}
		_ = json.Unmarshal([]byte(doc), &u)
		if !exists && !u.Upsert {
			return 404, "document_missing_exception"
		}
		m := map[string]any{}
		_ = json.Unmarshal(old, &m)
		for k, v := range u.Doc {
			m[k] = v
		}
		b, _ := json.Marshal(m)
		f.put(id, string(b))
		return 200, ""
	}
	if !exists {
		return 404, ""
	}
	delete(f.docs, id)
	for i, x := range f.ids {
		if x == id {
			f.ids = append(f.ids[:i:i], f.ids[i+1:]...)
			break
		}
	}
	return 200, ""
}

// count is how many requests had a path with this end.
func (f *fakeES) count(method, end string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, r := range f.requests {
		if r.method == method && strings.HasSuffix(r.path, end) {
			n++
		}
	}
	return n
}

// open is how many scrolls are open.
func (f *fakeES) open() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.scrolls)
}
