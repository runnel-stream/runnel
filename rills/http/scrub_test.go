package main

import (
	"encoding/base64"
	"encoding/json"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// A server that repeats the login in its error page does not get it into the
// log, however it writes it.
func TestEchoedLoginIsNotLogged(t *testing.T) {
	const user, pass = "sk_live_SENTINEL", `p&"SENTINEL/ <word>`
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	inJSON := func(s string) string { b, _ := json.Marshal(s); return string(b) }
	bearer := []string{"api/token", secret}
	basic := []string{"api/username", user, "api/password", pass}
	for name, tc := range map[string]struct {
		files []string
		auth  string
		echo  string // the body; "": the header as it came
		not   []string
	}{
		"bearer":              {bearer, `"type":"bearer"`, "", []string{secret}},
		"bearer, base64":      {bearer, `"type":"bearer"`, b64(secret), []string{b64(secret)}},
		"token with blanks":   {[]string{"api/token", " " + secret + " \n"}, `"type":"bearer"`, "", []string{secret}},
		"custom header":       {bearer, `"type":"header","header":"X-Api-Key"`, "", []string{secret}},
		"basic":               {basic, `"type":"basic"`, "", []string{b64(user + ":" + pass)}},
		"basic, decoded":      {basic, `"type":"basic"`, user + ":" + pass, []string{user, pass, "SENTINEL"}},
		"password":            {basic, `"type":"basic"`, "bad password " + pass, []string{"SENTINEL"}},
		"password in JSON":    {basic, `"type":"basic"`, `{"password":` + inJSON(pass) + `}`, []string{"SENTINEL"}},
		"password in HTML":    {basic, `"type":"basic"`, "<p>" + html.EscapeString(pass) + "</p>", []string{"SENTINEL"}},
		"password in a URL":   {basic, `"type":"basic"`, "/login?p=" + url.QueryEscape(pass), []string{"SENTINEL"}},
		"password, base64":    {basic, `"type":"basic"`, b64(pass), []string{strings.TrimRight(b64(pass), "=")}},
		"username":            {basic, `"type":"basic"`, "no user " + user, []string{user}},
		"username, base64":    {basic, `"type":"basic"`, b64(user), []string{strings.TrimRight(b64(user), "=")}},
		"cut inside the echo": {bearer, `"type":"bearer"`, strings.Repeat("x", errorSnippet-8) + secret, []string{secret[:8]}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
				if tc.echo != "" {
					io.WriteString(w, tc.echo)
					return
				}
				io.WriteString(w, "refused: "+r.Header.Get("Authorization")+r.Header.Get("X-Api-Key"))
			}))
			defer srv.Close()
			code, out, errb := runHTTP(t, creds(t, login(srv, tc.files...)),
				`{"mode":"source","url":"`+srv.URL+`/x?q=in-the-query","auth":{"credential":"api","allowPlaintext":true,`+tc.auth+`}}`, nil)
			if code != 1 || out != "" || !strings.Contains(errb, "HTTP 401") || !strings.Contains(errb, "***") || strings.Contains(errb, "in-the-query") {
				t.Errorf("exit %d, stdout %q: %s", code, out, errb)
			}
			for _, s := range tc.not {
				if strings.Contains(errb, s) {
					t.Errorf("%q is in the log: %s", s, errb)
				}
			}
		})
	}
}

// A value written to the credential file while the node runs is scrubbed too,
// and so is the one before it.
func TestRotatedLoginIsNotLogged(t *testing.T) {
	const next = "rotated-token-value"
	var dir string
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			if err := os.WriteFile(filepath.Join(dir, "api", "token"), []byte(next), 0o600); err != nil {
				t.Error(err)
			}
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+next {
			t.Errorf("the second request has %q", got)
		}
		http.Error(w, "not "+next+", nor "+secret, http.StatusUnauthorized)
	}))
	defer srv.Close()
	dir = creds(t, login(srv, "api/token", secret))
	code, _, errb := runHTTP(t, dir, `{"url":"`+srv.URL+`","auth":{"credential":"api","type":"bearer","allowPlaintext":true}}`, strings.NewReader("{}\n{}\n"))
	if code != 1 || n.Load() != 2 || !strings.Contains(errb, `"not ***, nor ***\n"`) {
		t.Fatalf("exit %d, %d requests: %s", code, n.Load(), errb)
	}
}

// A secret too short to take out is reported, once, and not shown.
func TestShortSecretWarns(t *testing.T) {
	srv, _ := counted(t, httptest.NewServer)
	code, _, errb := runHTTP(t, creds(t, login(srv, "api/username", "ann", "api/password", "zq7")),
		`{"url":"`+srv.URL+`","auth":{"credential":"api","type":"basic","allowPlaintext":true}}`, strings.NewReader("{}\n{}\n"))
	want := "http: WARNING: the password of the credential api has fewer than 6 characters: it is not taken out of the server's texts in this log\n"
	if code != 0 || errb != want {
		t.Fatalf("exit %d, stderr %q, want %q", code, errb, want)
	}
}

// Output response has the response's headers, never the request's.
func TestRequestHeadersAreNotWritten(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") }))
	defer srv.Close()
	for _, auth := range []string{`"type":"bearer"`, `"type":"header","header":"X-Api-Key"`} {
		code, out, errb := runHTTP(t, creds(t, login(srv, "api/token", secret)),
			`{"mode":"source","output":"response","url":"`+srv.URL+`","headers":{"X-Mine":"mine"},"auth":{"credential":"api","allowPlaintext":true,`+auth+`}}`, nil)
		if code != 0 || !strings.Contains(out, `"status":200`) || strings.Contains(out, secret) || strings.Contains(out, "Authorization") ||
			strings.Contains(out, "X-Api-Key") || strings.Contains(out, "X-Mine") {
			t.Errorf("exit %d, stdout %q: %s", code, out, errb)
		}
	}
}

func TestScrubOtherSpellings(t *testing.T) {
	const tok = "ab/cd+ef?gh=ij"
	s := &scrubber{}
	s.add(tok)
	urlSafe := strings.TrimRight(base64.URLEncoding.EncodeToString([]byte(tok)), "=")
	for name, text := range map[string]string{
		"JSON with escaped slash": `{"token":"ab\/cd+ef?gh=ij"}`,
		"lower-case escapes":      "token=" + strings.ToLower(url.QueryEscape(tok)),
		"URL-safe base64":         "auth " + urlSafe,
	} {
		if got := s.scrub(text); !strings.Contains(got, "***") || strings.Contains(got, "cd+ef") || strings.Contains(got, urlSafe) {
			t.Errorf("%s: %s", name, got)
		}
	}
}
