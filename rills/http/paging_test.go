package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// pageServer answers with handle and keeps the URLs it was asked for.
type pageServer struct {
	*httptest.Server
	mu   sync.Mutex
	asks []string
}

func newPages(t *testing.T, handle func(w http.ResponseWriter, r *http.Request, base string)) *pageServer {
	t.Helper()
	p := &pageServer{}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.asks = append(p.asks, r.URL.RequestURI())
		p.mu.Unlock()
		handle(w, r, "http://"+r.Host)
	}))
	t.Cleanup(p.Close)
	return p
}

// asked is the URLs asked for since the last call.
func (p *pageServer) asked() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	a := p.asks
	p.asks = nil
	return a
}

func source(url, paging string) string {
	return `{"mode":"source","url":"` + url + `","paging":` + paging + `}`
}

// wantPages runs cfg and compares its rows and the requests made.
func wantPages(t *testing.T, srv *pageServer, cfg, in, out string, asked ...string) string {
	t.Helper()
	code, got, errb := runHTTP(t, "", cfg, strings.NewReader(in))
	if code != 0 || got != out {
		t.Errorf("exit %d, stdout\n%s\nwant\n%s\nstderr %s", code, got, out, errb)
	}
	if a := srv.asked(); !reflect.DeepEqual(a, asked) {
		t.Errorf("asked for %q, want %q", a, asked)
	}
	return errb
}

func TestPagingLink(t *testing.T) {
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		switch r.URL.Query().Get("after") {
		case "":
			w.Header().Add("Link", `<`+base+`/x>; rel="prev", <`+base+`/list?after=a,b&n=2>; rel="next"; title="a, \"b\""`)
			fmt.Fprint(w, `[1]`)
		case "a,b": // relative, in a second header, among other relations
			w.Header().Add("Link", `</first>; rel=first`)
			w.Header().Add("Link", `<?after=c>;REL="last NEXT"`)
			fmt.Fprint(w, "[2]\n")
		default:
			w.Header().Add("Link", `</first>; rel="first"`)
			fmt.Fprint(w, `not JSON`)
		}
	})
	log := wantPages(t, srv, source(srv.URL+"/list?n=2", `{"type":"link"}`), "", "[1]\n[2]\nnot JSON\n",
		"/list?n=2", "/list?after=a,b&n=2", "/list?after=c")
	if !strings.Contains(log, "/list: 3") || strings.Contains(log, "after") {
		t.Errorf("log %q", log)
	}
}

func TestPagingNextURL(t *testing.T) {
	last := `{"links":{"next":null}}`
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		switch r.URL.Path {
		case "/v1/list":
			fmt.Fprintf(w, `{"links":{"next":"%s/v1/p2?t=x y"}}`, strings.Replace(base, "http", "HTTP", 1))
		case "/v1/p2":
			fmt.Fprint(w, `{"links":{"next":"p3#part"}}`)
		case "/v1/p3":
			http.Redirect(w, r, "/v2/dir/p3", http.StatusFound)
		case "/v2/dir/p3": // relative to where the redirect led
			fmt.Fprint(w, `{"links":{"next":"p4"}}`)
		default:
			fmt.Fprint(w, last)
		}
	})
	for _, last = range []string{`{"links":{"next":null}}`, `{"links":{"next":""}}`, `{"links":{}}`, `{}`, `[]`} {
		code, out, errb := runHTTP(t, "", source(srv.URL+"/v1/list", `{"type":"nextUrl","path":"links.next"}`), nil)
		if code != 0 || strings.Count(out, "\n") != 4 || !strings.HasSuffix(out, last+"\n") {
			t.Errorf("%s: exit %d, stdout %s: %s", last, code, out, errb)
		}
		want := []string{"/v1/list", "/v1/p2?t=x%20y", "/v1/p3", "/v2/dir/p3", "/v2/dir/p4"}
		if a := srv.asked(); !reflect.DeepEqual(a, want) {
			t.Errorf("asked for %q", a)
		}
	}
}

func TestPagingCursor(t *testing.T) {
	last := ""
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		switch r.URL.Query().Get("c") {
		case "":
			fmt.Fprint(w, `{"meta":{"next":"a&b=/+"},"more":true}`)
		case "a&b=/+":
			fmt.Fprint(w, `{"meta":{"next":12345678901234567890}}`)
		default:
			fmt.Fprint(w, last)
		}
	})
	for _, last = range []string{`{"meta":{"next":"z"},"more":false}`, `{"meta":{"next":null}}`, `{"meta":{"next":""},"more":null}`, `{}`} {
		wantPages(t, srv, source(srv.URL+"/l?q=a;b&z=1", `{"type":"cursor","path":"meta.next","param":"c","morePath":"more"}`), "",
			`{"meta":{"next":"a&b=/+"},"more":true}`+"\n"+`{"meta":{"next":12345678901234567890}}`+"\n"+last+"\n",
			"/l?q=a;b&z=1", "/l?q=a;b&z=1&c=a%26b%3D%2F%2B", "/l?q=a;b&z=1&c=12345678901234567890")
	}
}

func TestPagingPage(t *testing.T) {
	last := ""
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		q := r.URL.Query()
		n, _ := strconv.Atoi(q.Get("page") + q.Get("p"))
		if n >= 3 {
			if last == "204" {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			fmt.Fprint(w, last)
			return
		}
		if q.Has("p") {
			fmt.Fprintf(w, `{"d":{"items":[{"id":%d}]}}`, n)
			return
		}
		fmt.Fprintf(w, `[%d]`, n)
	})
	last = "[]"
	wantPages(t, srv, source(srv.URL+"/l", `{"type":"page"}`), "", "[1]\n[2]\n[]\n", "/l?page=1", "/l?page=2", "/l?page=3")
	for _, last = range []string{`{"d":{"items":[ ]}}`, `{"d":{"items":null}}`, `{"d":{}}`, `{"total":2}`} {
		wantPages(t, srv, source(srv.URL+"/l?a=1", `{"type":"page","param":"p","start":2,"itemsPath":"d.items"}`), "",
			`{"d":{"items":[{"id":2}]}}`+"\n"+last+"\n", "/l?a=1&p=2", "/l?a=1&p=3")
	}
	last = "204"
	wantPages(t, srv, source(srv.URL+"/l", `{"type":"page","start":0}`), "", "[0]\n[1]\n[2]\n", "/l?page=0", "/l?page=1", "/l?page=2", "/l?page=3")
}

func TestPagingOffset(t *testing.T) {
	const total = 5
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		q := r.URL.Query()
		from, _ := strconv.Atoi(q.Get("offset"))
		size := 2
		if n, err := strconv.Atoi(q.Get("n")); err == nil {
			size = n
		}
		items := []int{}
		for i := from; i < total && i < from+size; i++ {
			items = append(items, i)
		}
		b, _ := json.Marshal(items)
		if q.Has("n") {
			fmt.Fprintf(w, `{"rows":%s}`, b)
			return
		}
		w.Write(b)
	})
	wantPages(t, srv, source(srv.URL+"/l", `{"type":"offset"}`), "", "[0,1]\n[2,3]\n[4]\n[]\n",
		"/l?offset=0", "/l?offset=2", "/l?offset=4", "/l?offset=5")
	// A page shorter than limit is the last.
	wantPages(t, srv, source(srv.URL+"/l", `{"type":"offset","itemsPath":"rows","limitParam":"n","limit":3}`), "",
		`{"rows":[0,1,2]}`+"\n"+`{"rows":[3,4]}`+"\n", "/l?n=3&offset=0", "/l?n=3&offset=3")
	// A full last page takes one more request.
	wantPages(t, srv, source(srv.URL+"/l", `{"type":"offset","itemsPath":"rows","limitParam":"n","limit":5}`), "",
		`{"rows":[0,1,2,3,4]}`+"\n"+`{"rows":[]}`+"\n", "/l?n=5&offset=0", "/l?n=5&offset=5")
}

func TestPagingPerRow(t *testing.T) {
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		if r.Header.Get("X-Row") == "" {
			t.Error("a page without the row's header")
		}
		next := `null`
		if r.URL.Query().Get("c") == "" {
			next = `"same"` // in both rows: a loop only within one fetch
		}
		fmt.Fprintf(w, `{"u":%q,"next":%s}`, r.URL.Path, next)
	})
	log := wantPages(t, srv, `{"url":"`+srv.URL+`/u/{{id}}","params":{"q":"{{id}}"},"headers":{"X-Row":"{{id}}"},"paging":{"type":"cursor","path":"next","param":"c"}}`,
		"{\"id\":1}\n{\"id\":2}\n",
		`{"u":"/u/1","next":"same"}`+"\n"+`{"u":"/u/1","next":null}`+"\n"+`{"u":"/u/2","next":"same"}`+"\n"+`{"u":"/u/2","next":null}`+"\n",
		"/u/1?q=1", "/u/1?q=1&c=same", "/u/2?q=2", "/u/2?q=2&c=same")
	if !strings.Contains(log, "pages fetched: 4, for 2 input rows") {
		t.Errorf("log %q", log)
	}
}

func TestPagingMaxPages(t *testing.T) {
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		n, _ := strconv.Atoi(r.URL.Query().Get("page") + r.URL.Query().Get("c"))
		if n >= 3 && r.URL.Query().Has("c") {
			fmt.Fprint(w, `{}`)
			return
		}
		fmt.Fprintf(w, `{"items":[1],"next":%d}`, n+1)
	})
	code, _, errb := runHTTP(t, "", source(srv.URL+"/l?k=hidden", `{"type":"page","itemsPath":"items","maxPages":3}`), nil)
	if code != 1 || !strings.Contains(errb, "more than 3 pages (paging.maxPages)") || strings.Contains(errb, "hidden") || len(srv.asked()) != 3 {
		t.Errorf("exit %d: %s", code, errb)
	}
	// Four pages: 4 is enough, 3 is not.
	for limit, want := range map[int]int{3: 1, 4: 0} {
		code, _, errb := runHTTP(t, "", source(srv.URL, fmt.Sprintf(`{"type":"cursor","path":"next","param":"c","maxPages":%d}`, limit)), nil)
		if code != want {
			t.Errorf("maxPages %d: exit %d: %s", limit, code, errb)
		}
	}
	code, _, errb = runHTTP(t, "", source(srv.URL, `{"type":"page","itemsPath":"items"}`), nil)
	if code != 1 || !strings.Contains(errb, "more than 1000 pages") {
		t.Errorf("default: exit %d: %s", code, errb)
	}
}

func TestPagingLoop(t *testing.T) {
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/self":
			w.Header().Set("Link", `<>; rel=next`)
		case "/link": // 1, 2, 3, then 2 again
			w.Header().Set("Link", `</link?p=`+map[string]string{"": "TOKEN2", "TOKEN2": "TOKEN3", "TOKEN3": "TOKEN2"}[q.Get("p")]+`>; rel=next`)
		}
		fmt.Fprint(w, `{"next":"TOKEN2"}`)
	})
	for _, tc := range []struct {
		path, paging string
		asks         int
	}{
		{"/self", `{"type":"link"}`, 1},
		{"/link", `{"type":"link"}`, 3},
		{"/c", `{"type":"cursor","path":"next","param":"c"}`, 2},
		{"/c?c=TOKEN2", `{"type":"cursor","path":"next","param":"c"}`, 1}, // the config's own cursor
	} {
		code, _, errb := runHTTP(t, "", source(srv.URL+tc.path, tc.paging), nil)
		if a := srv.asked(); code != 1 || !strings.Contains(errb, "twice") || strings.Contains(errb, "TOKEN") || len(a) != tc.asks {
			t.Errorf("%s: exit %d, asked %q: %s", tc.path, code, a, errb)
		}
	}
}

// Every page is on the config's server, with a login and without.
func TestPagingOtherServerRefused(t *testing.T) {
	hits := make(chan string, 10)
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits <- r.URL.String() }))
	defer trap.Close()
	next := ""
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/list" {
			hits <- r.URL.String()
		}
		if !strings.Contains(next, "\x7f") {
			w.Header().Set("Link", `<`+next+`>; rel="next"`)
		}
		b, _ := json.Marshal(map[string]string{"next": next})
		w.Write(b)
	})
	plain, tls := httptest.NewServer(handler), httptest.NewTLSServer(handler)
	defer plain.Close()
	defer tls.Close()
	trapHost := strings.TrimPrefix(trap.URL, "http://")
	for _, srv := range []*httptest.Server{plain, tls} {
		host := srv.Listener.Addr().String()
		other := "https"
		if srv.TLS != nil {
			other = "http"
		}
		for _, tc := range []struct{ next, want string }{
			{trap.URL + "/x?t=TOKEN", trapHost},
			{"//" + trapHost + "/x?t=TOKEN", trapHost},
			{other + "://" + host + "/x?t=TOKEN", host + `" over ` + other},
			{"http://localhost:1/x?t=TOKEN", "localhost:1"},
			{"http://169.254.169.254/x?t=TOKEN", "169.254.169.254"},
			{"http://TOKEN@" + host + "/x", "user name"},
			{"http://TOKEN:TOKEN@" + trapHost + "/x", "user name"},
			{"file:///etc/TOKEN", "not an http or https URL"},
			{"https:TOKEN", "not an http or https URL"},
			{"http://%zz/TOKEN", "does not parse"},
			{"/x\x7f?t=TOKEN", "does not parse"},
		} {
			next = tc.next
			for _, paging := range []string{`{"type":"link"}`, `{"type":"nextUrl","path":"next"}`} {
				if strings.Contains(next, "\x7f") && strings.Contains(paging, "link") {
					continue // not a header; see TestPagingTokensAreNotLogged
				}
				for _, auth := range []bool{true, false} {
					if !auth && srv.TLS != nil {
						continue // no way to trust the server's certificate
					}
					dir, cfg := "", `{"mode":"source","url":"`+srv.URL+`/list","retries":0,"paging":`+paging
					if auth {
						files := login(srv, "api/token", secret)
						files["api/hosts"] = "*" // hosts would allow the other server
						if srv.TLS != nil {
							files["api/ca"] = serverCA(srv)
						}
						dir = creds(t, files)
						cfg += `,"auth":{"credential":"api","type":"bearer","allowPlaintext":true}`
					}
					code, _, errb := runHTTP(t, dir, cfg+"}", nil)
					if code != 1 || !strings.Contains(errb, tc.want) || !strings.Contains(errb, "page 1") || strings.Contains(errb, "TOKEN") || strings.Contains(errb, secret) {
						t.Errorf("%q, auth %v, %s: exit %d: %s", next, auth, paging, code, errb)
					}
				}
			}
		}
	}
	select {
	case u := <-hits:
		t.Errorf("a refused URL was fetched: %s", u)
	default:
	}
}

func TestSameServer(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		same bool
	}{
		{"https://api.example.com/x", "https://API.example.com:443/y", true},
		{"http://api.example.com:80", "http://api.example.com.", true},
		{"http://[::1]:8080", "http://[0:0:0:0:0:0:0:1]:8080", true},
		{"https://api.example.com", "https://api.example.com:8443", false},
		{"https://api.example.com", "http://api.example.com", false},
		{"https://api.example.com:443", "http://api.example.com:443", false},
		{"https://api.example.com", "https://api.example.com.evil.net", false},
		{"https://api.example.com", "https://example.com", false},
	} {
		a, _ := url.Parse(tc.a)
		b, _ := url.Parse(tc.b)
		if sameServer(a, b) != tc.same || sameServer(b, a) != tc.same {
			t.Errorf("%s and %s: want %v", tc.a, tc.b, tc.same)
		}
	}
}

// The credential's hosts is read before each page.
func TestPagingChecksHostsPerPage(t *testing.T) {
	var dir string
	var srv *pageServer
	srv = newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		if r.Header.Get("Authorization") != "Bearer "+secret {
			t.Error("a page without the login")
		}
		if r.URL.Query().Get("page") == "2" {
			if err := os.WriteFile(filepath.Join(dir, "api", "hosts"), []byte("other.example.com"), 0o600); err != nil {
				t.Error(err)
			}
		}
		fmt.Fprint(w, `[1]`)
	})
	dir = creds(t, login(srv.Server, "api/token", secret))
	code, _, errb := runHTTP(t, dir, `{"mode":"source","url":"`+srv.URL+`","paging":{"type":"page"},"auth":{"credential":"api","type":"bearer","allowPlaintext":true}}`, nil)
	if code != 1 || !strings.Contains(errb, "page 3") || !strings.Contains(errb, "hosts") || len(srv.asked()) != 2 {
		t.Errorf("exit %d: %s", code, errb)
	}
}

// A page tried again is neither left out nor written twice.
func TestPagingRetriesAMiddlePage(t *testing.T) {
	for name, fail := range map[string]func(w http.ResponseWriter){
		"503": func(w http.ResponseWriter) { http.Error(w, `[9]`, http.StatusServiceUnavailable) },
		"cut off": func(w http.ResponseWriter) {
			w.Header().Set("Content-Length", "100")
			fmt.Fprint(w, `[9`)
		},
	} {
		tries := map[string]int{}
		srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
			o := r.URL.Query().Get("offset")
			if tries[o]++; o == "1" && tries[o] < 3 {
				fail(w)
				return
			}
			fmt.Fprint(w, map[string]string{"0": "[0]", "1": "[1]", "2": "[2]", "3": "[]"}[o])
		})
		t.Run(name, func(t *testing.T) {
			wantPages(t, srv, source(srv.URL, `{"type":"offset"}`), "", "[0]\n[1]\n[2]\n[]\n",
				"/?offset=0", "/?offset=1", "/?offset=1", "/?offset=1", "/?offset=2", "/?offset=3")
		})
	}
}

func TestPagingResponseOutput(t *testing.T) {
	status := map[string]int{}
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		p := r.URL.Query().Get("page")
		if s := status[p]; s != 0 {
			w.WriteHeader(s)
			return
		}
		fmt.Fprint(w, map[string]string{"1": "[1]", "2": "[2]", "3": "[]"}[p])
	})
	cfg := `{"mode":"source","output":"response","retries":0,"url":"` + srv.URL + `","paging":{"type":"page"}}`
	run := func() (int, []string, string) {
		code, out, errb := runHTTP(t, "", cfg, nil)
		var rows []string
		for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
			var row struct {
				Status int
				Body   json.RawMessage
			}
			if err := json.Unmarshal([]byte(l), &row); err != nil {
				t.Fatalf("%q: %v", l, err)
			}
			rows = append(rows, fmt.Sprintf("%d %s", row.Status, row.Body))
		}
		return code, rows, errb
	}
	if code, rows, errb := run(); code != 0 || !reflect.DeepEqual(rows, []string{"200 [1]", "200 [2]", "200 []"}) {
		t.Errorf("exit %d, rows %q: %s", code, rows, errb)
	}
	// A first page with an error status is a row, as without paging.
	status["1"] = 404
	if code, rows, errb := run(); code != 0 || len(rows) != 1 || !strings.HasPrefix(rows[0], "404") {
		t.Errorf("exit %d, rows %q: %s", code, rows, errb)
	}
	// On a later one it would look like the end of the list.
	delete(status, "1")
	status["2"] = 500
	if code, rows, errb := run(); code != 1 || len(rows) != 1 || !strings.Contains(errb, "page 2") || !strings.Contains(errb, "HTTP 500") {
		t.Errorf("exit %d, rows %q: %s", code, rows, errb)
	}
}

func TestPagingBounds(t *testing.T) {
	long := strings.Repeat("a", maxNext+1)
	next, link := "", ""
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		if r.URL.RawQuery != "" {
			fmt.Fprint(w, `{}`)
			return
		}
		if link != "" {
			w.Header().Set("Link", link)
		}
		fmt.Fprintf(w, `{"next":"%s"}`, next)
	})
	for _, tc := range []struct{ next, link, paging, want string }{
		{long, "", `{"type":"cursor","path":"next","param":"c"}`, "more than 8192 bytes"},
		{long[1:], "", `{"type":"cursor","path":"next","param":"c"}`, ""},
		{"?q=" + long, "", `{"type":"nextUrl","path":"next"}`, "more than 8192 bytes"},
		{"?q=" + long[:8000], "", `{"type":"nextUrl","path":"next"}`, ""},
		{"", `<?q=` + long + `>; rel=next`, `{"type":"link"}`, "more than 8192 bytes"},
		{"", strings.Repeat(`</a>; rel=prev, `, 5000) + `<?q=aaaa>; rel=next`, `{"type":"link"}`, "more than 65536 bytes"},
		{"", `<?q=aaaa; rel=next`, `{"type":"link"}`, "Link header cannot be read"},
	} {
		next, link = tc.next, tc.link
		code, _, errb := runHTTP(t, "", source(srv.URL, tc.paging), nil)
		if (code == 0) != (tc.want == "") || !strings.Contains(errb, tc.want) || strings.Contains(errb, "aaaa") {
			t.Errorf("%s, %d bytes: exit %d: %.300s", tc.paging, len(next)+len(link), code, errb)
		}
	}
}

// Neither a cursor nor a next URL gets into the log, whatever goes wrong with
// the page it is for.
func TestPagingTokensAreNotLogged(t *testing.T) {
	const token = "TOKENvalue"
	for name, fail := range map[string]http.HandlerFunc{
		"echoed": func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "bad cursor "+r.URL.RawQuery, http.StatusBadRequest)
		},
		"too large": func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, strings.Repeat("x", 2000)) },
		"not JSON":  func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, token) },
		"cut off": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "9")
			fmt.Fprint(w, "x")
		},
		"bad redirect": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "/%zz?"+r.URL.RawQuery)
			w.WriteHeader(http.StatusFound)
		},
		"bad header": func(w http.ResponseWriter, r *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nLink: </?%s\x7f>; rel=next\r\n\r\n", r.URL.RawQuery)
			conn.Close()
		},
		"other redirect": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "http://localhost:1/?"+r.URL.RawQuery)
			w.WriteHeader(http.StatusFound)
		},
	} {
		srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
			if r.URL.RawQuery != "" {
				fail(w, r)
				return
			}
			fmt.Fprintf(w, `{"next":"%s","url":"/?c=%s"}`, token, token)
		})
		for _, paging := range []string{`{"type":"cursor","path":"next","param":"c"}`, `{"type":"nextUrl","path":"url"}`} {
			code, _, errb := runHTTP(t, "", `{"mode":"source","retries":0,"maxBodyBytes":1000,"url":"`+srv.URL+`","paging":`+paging+`}`, nil)
			if code != 1 || !strings.Contains(errb, "page 2") || strings.Contains(errb, token) {
				t.Errorf("%s, %s: exit %d: %s", name, paging, code, errb)
			}
		}
	}
}

func TestPagingBadBodies(t *testing.T) {
	body := ""
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) { fmt.Fprint(w, body) })
	const cursor = `{"type":"cursor","path":"next","param":"c","morePath":"more"}`
	for _, tc := range []struct{ body, paging, want string }{
		{``, cursor, "not JSON"},
		{`{"next":"a"`, cursor, "not JSON"},
		{`{"next":{}}`, cursor, "not a string or number"},
		{`{"next":false}`, cursor, "not a string or number"},
		{`{"next":"a","more":"no"}`, cursor, "not true or false"},
		{`{"more":true}`, cursor, "no cursor"},
		{`{"next":7}`, `{"type":"nextUrl","path":"next"}`, "not a string"},
		{`{"items":[]}`, `{"type":"page"}`, "paging.itemsPath"},
		{`null`, `{"type":"page"}`, "not a list"},
		{`{"items":{}}`, `{"type":"offset","itemsPath":"items"}`, "items is not a list"},
	} {
		body = tc.body
		if code, _, errb := runHTTP(t, "", source(srv.URL, tc.paging), nil); code != 1 || !strings.Contains(errb, tc.want) {
			t.Errorf("%s: exit %d: %s", tc.body, code, errb)
		}
	}
}

func TestPagingBadConfig(t *testing.T) {
	for cfg, want := range map[string]string{
		`"paging":{}`:                                                "paging.type",
		`"paging":{"type":"next"}`:                                   "paging.type",
		`"method":"POST","paging":{"type":"link"}`:                   "method GET",
		`"method":"HEAD","paging":{"type":"link"}`:                   "method GET",
		`"paging":{"type":"nextUrl"}`:                                "paging.path is required",
		`"paging":{"type":"cursor","param":"c"}`:                     "paging.path is required",
		`"paging":{"type":"cursor","path":"c"}`:                      "paging.param is required",
		`"paging":{"type":"cursor","path":"a..b"}`:                   "empty step",
		`"paging":{"type":"link","path":"next"}`:                     "paging.path is not for type link",
		`"paging":{"type":"offset","limit":5}`:                       "go together",
		`"paging":{"type":"offset","limitParam":"n"}`:                "go together",
		`"paging":{"type":"page","start":-1}`:                        "paging.start",
		`"paging":{"type":"link","maxPages":0}`:                      "paging.maxPages",
		`"paging":{"type":"link","maxPages":100001}`:                 "paging.maxPages",
		`"params":{"page":"2"},"paging":{"type":"page"}`:             "set by paging",
		`"paging":{"type":"page","param":"k"}`:                       "set by paging",
		`"paging":{"type":"link","next":"x"}`:                        "unknown field",
		`"paging":{"type":"offset","limitParam":"offset","limit":5}`: "are the same",
	} {
		code, _, errb := runHTTP(t, "", `{"mode":"source","url":"http://127.0.0.1:1/?k=1",`+cfg+`}`, nil)
		if code != 1 || !strings.Contains(errb, want) {
			t.Errorf("%s: exit %d: %s", cfg, code, errb)
		}
	}
}

type chanWriter chan string

func (c chanWriter) Write(b []byte) (int, error) { c <- string(b); return len(b), nil }

// Rows of a page are passed on before the next page is asked for.
func TestPagingStreams(t *testing.T) {
	out := make(chan string, 10)
	srv := newPages(t, func(w http.ResponseWriter, r *http.Request, base string) {
		if r.URL.Query().Get("page") == "1" {
			fmt.Fprint(w, `[1]`)
			return
		}
		select {
		case got := <-out:
			if got != "[1]\n" {
				t.Errorf("wrote %q before page 2", got)
			}
		case <-time.After(5 * time.Second):
			t.Error("page 1 was not written before page 2 was asked for")
		}
		fmt.Fprint(w, `[]`)
	})
	c, err := newClient(options{scrub: &scrubber{}}, config{URL: srv.URL, Mode: "source", Paging: &pagingConfig{Type: "page"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.do(context.Background(), bufio.NewWriter(chanWriter(out)), nil, nil); err != nil {
		t.Fatal(err)
	}
}

func TestNextLink(t *testing.T) {
	for _, tc := range []struct {
		header, target string
		ok, bad        bool
	}{
		{``, "", false, false},
		{`<a>; rel="next"`, "a", true, false},
		{`<a>;rel=next`, "a", true, false},
		{` , <a> ; Rel = "prev  Next" ;`, "a", true, false},
		{`<a>; rel=nextish, <b>; title="rel=next, <c>; rel=next"`, "", false, false},
		{`<a>; rel=prev; rel=next`, "", false, false}, // the first rel counts
		{`<a,b;c>; x; rel=next`, "a,b;c", true, false},
		{`<a>; rel="next`, "", false, true},
		{`<a>; rel="next\`, "", false, true},
		{`<a>; rel="next"x`, "a", false, true},
		{`a; rel=next`, "", false, true},
		{`<a>; rel=next; anchor="/other"`, "", false, true},
	} {
		target, ok, err := nextLink([]string{tc.header})
		if (err != nil) != tc.bad || err == nil && (target != tc.target || ok != tc.ok) {
			t.Errorf("%s: %q %v %v", tc.header, target, ok, err)
		}
	}
}

func TestFind(t *testing.T) {
	const doc = ` { "a" : { "b\"}" : [ 1 , "x,]\\" , {"c":null} ] , "k" : 1 , "k" : -2.50 } , "\u0062" : "é" , "e" : {} , "l":[] } `
	for path, want := range map[string]string{
		`a.b"}.0`: `1`, `a.b"}.1`: `"x,]\\"`, `a.b"}.2.c`: `null`, `a.k`: `-2.50`, `b`: `"é"`, `e`: `{}`,
		`a.b"}.3`: "", `a.b"}.-1`: "", `a.b"}.x`: "", `a.k.0`: "", `e.x`: "", `l.0`: "", `0`: "", `b.0`: "",
	} {
		v, ok := find([]byte(doc), strings.Split(path, "."))
		if string(v) != want || ok != (want != "") {
			t.Errorf("%s: %q %v, want %q", path, v, ok, want)
		}
	}
	for list, want := range map[string]int{`[]`: 0, `[ ]`: 0, `[1]`: 1, `[[1,2],{"a":[3,4]},"],["]`: 3, `[1,2 , 3]`: 3} {
		if n := count([]byte(list)); n != want {
			t.Errorf("%s: %d items, want %d", list, n, want)
		}
	}
}

// FuzzFind compares find and count with encoding/json.
func FuzzFind(f *testing.F) {
	for _, s := range []string{`{"a":[1,{"b":"\"]"}]}`, `[[],{}]`, `"x"`, ` 1 `, `{"a":{"a":[true,false]}}`, `{"":1,"a":""}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if !json.Valid(b) {
			return
		}
		got, ok := find(b, []string{"a"})
		var want map[string]json.RawMessage
		_ = json.Unmarshal(b, &want)
		if w, there := want["a"]; ok != there || string(got) != string(w) {
			t.Fatalf("%q: %q %v, want %q", b, got, ok, w)
		}
		var list []json.RawMessage
		if whole, _ := find(b, nil); whole[0] == '[' {
			if err := json.Unmarshal(b, &list); err != nil || count(whole) != len(list) {
				t.Fatalf("%q: %d items, want %d", b, count(whole), len(list))
			}
		}
	})
}
