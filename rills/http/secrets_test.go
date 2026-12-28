package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

// counted is a server that counts its requests and answers with their
// Authorization.
func counted(t *testing.T, start func(http.Handler) *httptest.Server) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	n := new(atomic.Int32)
	srv := start(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		io.WriteString(w, r.Header.Get("Authorization"))
	}))
	t.Cleanup(srv.Close)
	return srv, n
}

// unread fails the test when the node reads its input.
type unread struct{ t *testing.T }

func (u unread) Read([]byte) (int, error) {
	u.t.Error("the input was read")
	return 0, io.EOF
}

func TestHostsOfTheCredential(t *testing.T) {
	srv, n := counted(t, httptest.NewServer)
	addr := srv.Listener.Addr().String()
	_, port, _ := strings.Cut(addr, ":")
	const malformed = "credential file api/hosts is not a list of host or host:port"
	const other = "config: the server in url, "
	for name, tc := range map[string]struct {
		hosts string // "-": no such key
		want  string // of the error; "": sent
	}{
		"host and port":     {addr, ""},
		"host":              {"127.0.0.1", ""},
		"in a list":         {"api.example.com, other:1\r\n\n " + addr + " \n", ""},
		"any":               {"*", ""},
		"any in a list":     {"api.example.com,*", ""},
		"missing":           {"-", "the credential api has no key hosts, so nothing was sent: add the key hosts to it with the servers the login is for, such as api.example.com, or * for any server"},
		"other host":        {"SENTINEL.example.com", other + addr + ", is not one of those the credential api is for"},
		"other port":        {"127.0.0.1:1", other},
		"port of other":     {"api.example.com:" + port, other},
		"start of the host": {"127.0.0", other},
		"empty":             {" ,\n", "credential file api/hosts is empty"},
		"an URL":            {srv.URL + "/SENTINEL", malformed},
		"port 0":            {"SENTINEL:0", malformed},
		"port too large":    {"SENTINEL:65536", malformed},
		"no port":           {"SENTINEL:", malformed},
		"wildcard":          {"*.SENTINEL.com", malformed},
		"spaces":            {addr + " SENTINEL", malformed},
		"bad after good":    {addr + ",SENTINEL/", malformed},
		"bad after any":     {"*,SENTINEL/", malformed},
	} {
		t.Run(name, func(t *testing.T) {
			n.Store(0)
			files := login(srv, "api/token", secret)
			if files["api/hosts"] = tc.hosts; tc.hosts == "-" {
				delete(files, "api/hosts")
			}
			var in io.Reader = strings.NewReader("{}\n{}\n")
			if tc.want != "" {
				in = unread{t}
			}
			code, out, errb := runHTTP(t, creds(t, files), `{"url":"`+srv.URL+`","auth":{"credential":"api","type":"bearer","allowPlaintext":true}}`, in)
			if strings.Contains(errb, secret) || strings.Contains(errb, "SENTINEL") {
				t.Errorf("the credential's content is in the log: %s", errb)
			}
			if tc.want != "" {
				if code != 1 || n.Load() != 0 || !strings.Contains(errb, tc.want) {
					t.Fatalf("exit %d, %d requests: %s", code, n.Load(), errb)
				}
				return
			}
			if code != 0 || n.Load() != 2 || strings.Count(out, "Bearer "+secret) != 2 {
				t.Fatalf("exit %d, %d requests, stdout %q: %s", code, n.Load(), out, errb)
			}
			warning := ""
			if strings.Contains(tc.hosts, "*") {
				warning = "http: WARNING: the key hosts of the credential api has *: whoever edits the Pipeline can have its login sent to any server\n"
			}
			if errb != warning {
				t.Errorf("stderr %q, want %q", errb, warning)
			}
		})
	}
}

func TestCheckHostsComparison(t *testing.T) {
	for _, tc := range []struct {
		url, hosts string
		ok         bool
	}{
		{"https://api.example.com/x", "api.example.com:443", true},
		{"https://api.example.com/x", "api.example.com:80", false},
		{"http://api.example.com/x", "api.example.com:80", true},
		{"http://api.example.com/x", "api.example.com:443", false},
		{"https://API.example.com./x", "api.Example.com", true},
		{"https://api.example.com:0443/x", "api.example.com:443", true},
		{"https://api.example.com:8443/x", "api.example.com", true},
		{"https://api.example.com@evil.example/x", "api.example.com", false},
		{"https://api.example.com.evil.example/x", "api.example.com", false},
		{"https://sub.api.example.com/x", "api.example.com", false},
		{"https://[::1]:8443/x", "[0:0::1]:8443", true},
		{"https://[::1]/x", "::1", true},
		{"https://[::1]/x", "::2", false},
		{"https://api.example.com:0/x", "*", false},
		{"https://api.example.com:70000/x", "*", false},
	} {
		u, err := url.Parse(tc.url)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := checkHosts("api", tc.hosts, u); (err == nil) != tc.ok {
			t.Errorf("%s with hosts %s: %v", tc.url, tc.hosts, err)
		}
	}
}

// The server is the config's: a row cannot name or change it.
func TestRowCannotChooseTheServer(t *testing.T) {
	srv, n := counted(t, httptest.NewServer)
	dir := creds(t, login(srv, "api/token", secret))
	auth := `,"auth":{"credential":"api","type":"bearer","allowPlaintext":true}}`
	for _, u := range []string{"{{u}}", "{{s}}://h/x", "http://{{h}}/x", "http://{{h}}", "http://api.{{h}}/x", "http://127.0.0.1{{h}}",
		"http://127.0.0.1:{{p}}/x", "http://127.0.0.1:1{{p}}", "http://{{u}}@127.0.0.1/x", "http://a{{b/c}}", "http://a{{b?c}}", "http://a{{b#c}}"} {
		code, _, errb := runHTTP(t, dir, `{"url":"`+u+`"`+auth, unread{t})
		if code != 1 || !strings.Contains(errb, "config: url") {
			t.Errorf("%s: exit %d: %s", u, code, errb)
		}
	}
	if n.Load() != 0 {
		t.Fatalf("%d requests sent", n.Load())
	}
	// Values after the host stay in the path and query.
	code, _, errb := runHTTP(t, dir, `{"url":"`+srv.URL+`/{{v}}?q={{v}}"`+auth, strings.NewReader(`{"v":"@evil.example/"}`+"\n"+`{"v":"//evil.example:1"}`+"\n"))
	if code != 0 || n.Load() != 2 {
		t.Fatalf("exit %d, %d requests: %s", code, n.Load(), errb)
	}
}

// The list is read before each request: a server the operator took out gets
// nothing more, and the refusal is not retried.
func TestHostsCheckedBeforeEachRequest(t *testing.T) {
	var dir string
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		if err := os.WriteFile(filepath.Join(dir, "api", "hosts"), []byte("api.example.com"), 0o600); err != nil {
			t.Error(err)
		}
	}))
	defer srv.Close()
	dir = creds(t, login(srv, "api/token", secret))
	code, _, errb := runHTTP(t, dir, `{"url":"`+srv.URL+`","retries":3,"auth":{"credential":"api","type":"bearer","allowPlaintext":true}}`, strings.NewReader("{}\n{}\n"))
	if code != 1 || n.Load() != 1 || !strings.Contains(errb, "line 2: config: the server in url") || strings.Contains(errb, secret) {
		t.Fatalf("exit %d, %d requests: %s", code, n.Load(), errb)
	}
}

func TestPlaintextNeedsBothYeses(t *testing.T) {
	srv, n := counted(t, httptest.NewServer)
	const reads = "url is http://, which sends the login over a connection anyone in the network path can read"
	const config = "http: config: " + reads + ": use https://; or, if it is meant, set auth.allowPlaintext: true, for which the credential needs the key allowPlaintext with the text true\n"
	const credential = "http: " + reads + ", and the credential api does not allow that, so nothing was sent: use https://, or give the credential the key allowPlaintext with the text true\n"
	for name, tc := range map[string]struct {
		config     string
		credential string // "-": no such key
		want       string // stderr
	}{
		"neither":           {``, "-", config},
		"only config":       {`,"allowPlaintext":true`, "-", credential},
		"only credential":   {``, "true", config},
		"config says false": {`,"allowPlaintext":false`, "true", config},
		"yes":               {`,"allowPlaintext":true`, "yes", credential},
		"True":              {`,"allowPlaintext":true`, "True", credential},
		"false":             {`,"allowPlaintext":true`, "false", credential},
		"empty":             {`,"allowPlaintext":true`, "", credential},
		"both":              {`,"allowPlaintext":true`, " true\n", ""},
	} {
		t.Run(name, func(t *testing.T) {
			n.Store(0)
			files := login(srv, "api/token", secret)
			if files["api/allowPlaintext"] = tc.credential; tc.credential == "-" {
				delete(files, "api/allowPlaintext")
			}
			code, _, errb := runHTTP(t, creds(t, files), `{"mode":"source","url":"`+srv.URL+`","auth":{"credential":"api","type":"bearer"`+tc.config+`}}`, nil)
			wantCode, wantN := 1, int32(0)
			if tc.want == "" {
				wantCode, wantN = 0, 1
			}
			if code != wantCode || n.Load() != wantN || errb != tc.want {
				t.Fatalf("exit %d, %d requests, stderr %q, want %q", code, n.Load(), errb, tc.want)
			}
		})
	}

	// With TLS neither is needed; without auth neither is http://.
	tlsSrv, n := counted(t, httptest.NewTLSServer)
	files := login(tlsSrv, "api/token", secret, "api/ca", serverCA(tlsSrv))
	if _, ok := files["api/allowPlaintext"]; ok {
		t.Fatal("the credential has the key allowPlaintext")
	}
	code, out, errb := runHTTP(t, creds(t, files), `{"mode":"source","url":"`+tlsSrv.URL+`","auth":{"credential":"api","type":"bearer"}}`, nil)
	if code != 0 || n.Load() != 1 || out != "Bearer "+secret+"\n" || errb != "" {
		t.Fatalf("https: exit %d, %d requests, stdout %q: %s", code, n.Load(), out, errb)
	}
	if code, _, errb := runHTTP(t, "", `{"mode":"source","url":"`+srv.URL+`"}`, nil); code != 0 || errb != "" {
		t.Fatalf("no auth: exit %d: %s", code, errb)
	}
}

// Only the server itself: another port, or http:// after https://, is another
// server.
func TestRedirectOnlyToTheSameServer(t *testing.T) {
	for _, tc := range []struct {
		from, to string
		ok       bool
	}{
		{"https://a:8443/x", "https://a:8443/y", true},
		{"https://a:8443/x", "http://a:8443/x", false},
		{"https://a/x", "http://a/x", false},
		{"http://a/x", "https://a/x", false},
		{"https://a/x", "https://a:8443/x", false},
		{"https://a/x", "https://b/x", false},
	} {
		from, _ := http.NewRequest("GET", tc.from, nil)
		to, _ := http.NewRequest("GET", tc.to, nil)
		if err := sameHostRedirect(to, []*http.Request{from}); (err == nil) != tc.ok {
			t.Errorf("%s to %s: %v", tc.from, tc.to, err)
		}
	}
}

// A proxy named by the node's environment would read a login sent over
// http://; https:// goes through one as a TLS tunnel.
func TestNoProxyForAPlaintextLogin(t *testing.T) {
	dir := creds(t, map[string]string{"api/token": secret, "api/hosts": "api.example.com", "api/allowPlaintext": "true"})
	for u, want := range map[string]bool{"http://api.example.com": false, "https://api.example.com": true} {
		c, err := newClient(options{credentialsDir: dir, scrub: &scrubber{}}, config{URL: u, Auth: &authConfig{Credential: "api", Type: "bearer", AllowPlaintext: true}})
		if err != nil {
			t.Fatal(err)
		}
		if got := c.http.Transport.(*http.Transport).Proxy != nil; got != want {
			t.Errorf("%s: may use a proxy: %v, want %v", u, got, want)
		}
	}
}

func TestDescriptorAuth(t *testing.T) {
	b, err := os.ReadFile("descriptor.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(string(b))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"needs the key `hosts`**", "`allowPlaintext`", "`ca`"} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
	for value, ok := range map[string]bool{`true`: true, `false`: true, `"true"`: false} {
		cfg := json.RawMessage(`{"url":"http://h","auth":{"credential":"api","type":"bearer","allowPlaintext":` + value + `}}`)
		if errs, err := params.ValidateConfig(d.ConfigSchema, cfg); err != nil || (len(errs) == 0) != ok {
			t.Errorf("allowPlaintext %s: %v %v", value, err, errs)
		}
	}
}
