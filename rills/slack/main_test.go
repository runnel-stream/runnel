package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const (
	token = "xoxb-SENTINEL-token-value"
	hook  = "https://hooks.slack.com/services/T000/B000/SENTINELhookvalue"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// creds makes a credentials directory where the credential "team" has keys.
func creds(t *testing.T, keys map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	must(t, os.MkdirAll(filepath.Join(dir, "team"), 0o755))
	for k, v := range keys {
		must(t, os.WriteFile(filepath.Join(dir, "team", k), []byte(v), 0o600))
	}
	return dir
}

func withToken(t *testing.T) string { return creds(t, map[string]string{"token": token + "\n"}) }
func withHook(t *testing.T) string  { return creds(t, map[string]string{"webhookUrl": hook + "\n"}) }

type message struct {
	url, auth, contentType string
	body                   map[string]any
}

type answer struct {
	status     int
	body       string
	retryAfter string
}

// fake stands in for Slack: a local server every request is sent to,
// whatever its host. It gives the answers in order, then accepts.
type fake struct {
	srv     *httptest.Server
	mu      sync.Mutex
	got     []message
	answers []answer
}

func newFake(t *testing.T, answers ...answer) *fake {
	f := &fake{answers: answers}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		m := message{url: r.Header.Get("X-Test-Url"), auth: r.Header.Get("Authorization"), contentType: r.Header.Get("Content-Type")}
		b, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(b, &m.body); err != nil {
			t.Errorf("request body %q: %v", b, err)
		}
		f.got = append(f.got, m)
		if len(f.answers) > 0 {
			a := f.answers[0]
			f.answers = f.answers[1:]
			if a.retryAfter != "" {
				w.Header().Set("Retry-After", a.retryAfter)
			}
			if a.status >= 300 && a.status < 400 {
				w.Header().Set("Location", "https://example.com/elsewhere")
			}
			w.WriteHeader(a.status)
			io.WriteString(w, a.body)
			return
		}
		if strings.HasPrefix(m.url, "https://hooks.") {
			io.WriteString(w, "ok")
			return
		}
		fmt.Fprintf(w, `{"ok":true,"channel":"C1","ts":"17.%d"}`, len(f.got))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fake) RoundTrip(r *http.Request) (*http.Response, error) {
	u, _ := url.Parse(f.srv.URL)
	r2 := r.Clone(r.Context())
	r2.Header.Set("X-Test-Url", r.URL.String())
	r2.URL.Scheme, r2.URL.Host = u.Scheme, u.Host
	return http.DefaultTransport.RoundTrip(r2)
}

func (f *fake) texts() []string {
	var out []string
	for _, m := range f.got {
		out = append(out, m.body["text"].(string))
	}
	return out
}

func runSlack(t *testing.T, tr http.RoundTripper, credDir, cfg, in string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), options{configPath: rilltest.Config(t, cfg), credentialsDir: credDir,
		retryWait: time.Millisecond, transport: tr}, strings.NewReader(in), &out, &errb)
	if strings.Contains(errb.String()+out.String(), "SENTINEL") {
		t.Errorf("a secret was written: %s%s", errb.String(), out.String())
	}
	return code, out.String(), errb.String()
}

func TestEachWithToken(t *testing.T) {
	f := newFake(t)
	in := `{"user": {"name":"Ann & <!channel>"}, "n":1.50}` + "\n" + `{"user":{"name":"Bo"},"n":2}` // no last line end
	code, out, errb := runSlack(t, f, withToken(t), `{"credential":"team","channel":"C1","text":"<!here> {{user.name}}: {{n}}"}`, in)
	if code != 0 || out != in+"\n" {
		t.Fatalf("exit %d, stdout %q: %s", code, out, errb)
	}
	if want := []string{"<!here> Ann &amp; &lt;!channel&gt;: 1.50", "<!here> Bo: 2"}; !reflect.DeepEqual(f.texts(), want) {
		t.Errorf("texts %q", f.texts())
	}
	m := f.got[0]
	if m.url != "https://slack.com/api/chat.postMessage" || m.auth != "Bearer "+token || m.body["channel"] != "C1" ||
		m.contentType != "application/json; charset=utf-8" || len(m.body) != 2 {
		t.Errorf("request %+v", m)
	}
}

func TestEachWithWebhook(t *testing.T) {
	f := newFake(t)
	code, out, errb := runSlack(t, f, withHook(t), `{"credential":"team","channel":"C1","text":"fixed"}`, "not json\n")
	if code != 0 || out != "not json\n" {
		t.Fatalf("exit %d, stdout %q: %s", code, out, errb)
	}
	if !strings.Contains(errb, "channel is not used") {
		t.Errorf("the log does not say that channel is not used: %q", errb)
	}
	if m := f.got[0]; m.url != hook || m.auth != "" || !reflect.DeepEqual(m.body, map[string]any{"text": "fixed"}) {
		t.Errorf("request %+v", m)
	}
}

func TestCredentialKeys(t *testing.T) {
	cfg := `{"credential":"team","channel":"C1","text":"x"}`
	for name, tc := range map[string]struct {
		keys map[string]string
		want string
	}{
		"neither":          {nil, "neither the key token nor the key webhookUrl"},
		"both":             {map[string]string{"token": token, "webhookUrl": hook}, "both"},
		"empty token":      {map[string]string{"token": "\n"}, "team/token is empty"},
		"two lines":        {map[string]string{"token": token + "\nx"}, "more than one line"},
		"space":            {map[string]string{"token": token + " x"}, "not a Slack token"},
		"http":             {map[string]string{"webhookUrl": "http://hooks.slack.com/services/SENTINEL"}, "https"},
		"other host":       {map[string]string{"webhookUrl": "https://example.com/services/SENTINEL"}, "hooks.slack.com"},
		"host suffix":      {map[string]string{"webhookUrl": "https://hooks.slack.com.example.com/SENTINEL"}, "hooks.slack.com"},
		"user info":        {map[string]string{"webhookUrl": "https://hooks.slack.com@example.com/SENTINEL"}, "hooks.slack.com"},
		"own user info":    {map[string]string{"webhookUrl": "https://SENTINEL@hooks.slack.com/x"}, "hooks.slack.com"},
		"port":             {map[string]string{"webhookUrl": "https://hooks.slack.com:8443/SENTINEL"}, "hooks.slack.com"},
		"other Slack host": {map[string]string{"webhookUrl": "https://slack.com/services/SENTINEL"}, "hooks.slack.com"},
		"no path":          {map[string]string{"webhookUrl": "https://hooks.slack.com/"}, "hooks.slack.com"},
		"not a URL":        {map[string]string{"webhookUrl": "https://hooks.slack.com/SENTINEL%zz"}, "hooks.slack.com"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			code, out, errb := runSlack(t, f, creds(t, tc.keys), cfg, "{}\n")
			if code != 1 || out != "" || len(f.got) != 0 || !strings.Contains(errb, tc.want) {
				t.Errorf("exit %d, %d requests: %s", code, len(f.got), errb)
			}
		})
	}
}

func TestBadConfig(t *testing.T) {
	for name, tc := range map[string]struct{ cfg, want string }{
		"no text":          {`{"credential":"team","channel":"C"}`, "text is required"},
		"no credential":    {`{"channel":"C","text":"x"}`, "credential"},
		"traversal":        {`{"credential":"../team","channel":"C","text":"x"}`, "credential"},
		"no channel":       {`{"credential":"team","text":"x"}`, "channel is required"},
		"channel template": {`{"credential":"team","channel":"{{c}}","text":"x"}`, "channel"},
		"mode":             {`{"credential":"team","channel":"C","text":"x","mode":"all"}`, "mode"},
		"open template":    {`{"credential":"team","channel":"C","text":"{{x"}`, "text"},
		"blocks object":    {`{"credential":"team","channel":"C","text":"x","blocks":{"type":"divider"}}`, "blocks"},
		"blocks empty":     {`{"credential":"team","channel":"C","text":"x","blocks":[]}`, "blocks"},
		"retries":          {`{"credential":"team","channel":"C","text":"x","maxRetries":-1}`, "maxRetries"},
		"thread summary":   {`{"credential":"team","channel":"C","text":"x","mode":"summary","threadKey":"k"}`, "threadKey"},
		"empty each":       {`{"credential":"team","channel":"C","text":"x","sendWhenEmpty":true}`, "sendWhenEmpty"},
		"summary field":    {`{"credential":"team","channel":"C","text":"{{id}}","mode":"summary"}`, "count, first and last"},
		"summary block":    {`{"credential":"team","channel":"C","text":"x","mode":"summary","blocks":[{"a":"{{id}}"}]}`, "count, first and last"},
		"empty first":      {`{"credential":"team","channel":"C","text":"{{first.id}}","mode":"summary","sendWhenEmpty":true}`, "sendWhenEmpty"},
		"token in config":  {`{"credential":"team","channel":"C","text":"x","token":"t"}`, "token"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			code, _, errb := runSlack(t, f, withToken(t), tc.cfg, "{}\n")
			if code != 1 || len(f.got) != 0 || !strings.Contains(errb, tc.want) {
				t.Errorf("exit %d, %d requests: %s", code, len(f.got), errb)
			}
		})
	}
	code, _, errb := runSlack(t, newFake(t), withHook(t), `{"credential":"team","text":"x","threadKey":"{{k}}"}`, "{}\n")
	if code != 1 || !strings.Contains(errb, "threadKey") || !strings.Contains(errb, "webhook") {
		t.Errorf("threadKey with a webhook: exit %d: %s", code, errb)
	}
}

func TestBlocks(t *testing.T) {
	f := newFake(t)
	cfg := `{"credential":"team","channel":"C1","text":"{{n}}","blocks":[
		{"type":"section","text":{"type":"mrkdwn","text":"*{{n}}*"},"fields":[{"type":"plain_text","text":"{{n}}","emoji":true}]},
		{"type":"image","image_url":"{{u}}","alt_text":"x"}]}`
	code, _, errb := runSlack(t, f, withToken(t), cfg, `{"n":"a<b","u":"https://x/?a=1&b=2"}`+"\n")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	var want any
	must(t, json.Unmarshal([]byte(`[{"type":"section","text":{"type":"mrkdwn","text":"*a&lt;b*"},"fields":[{"type":"plain_text","text":"a<b","emoji":true}]},
		{"type":"image","image_url":"https://x/?a=1&b=2","alt_text":"x"}]`), &want))
	if got := f.got[0].body["blocks"]; !reflect.DeepEqual(got, want) {
		t.Errorf("blocks %v", got)
	}
}

func TestThreads(t *testing.T) {
	f := newFake(t)
	in := `{"k":"a"}` + "\n" + `{"k":"b"}` + "\n" + `{"k":"a"}` + "\n" + `{"k":"a"}` + "\n"
	code, out, errb := runSlack(t, f, withToken(t), `{"credential":"team","channel":"C1","text":"x","threadKey":"{{k}}"}`, in)
	if code != 0 || out != in {
		t.Fatalf("exit %d, stdout %q: %s", code, out, errb)
	}
	var got []any
	for _, m := range f.got {
		got = append(got, m.body["thread_ts"])
	}
	if want := []any{nil, nil, "17.1", "17.1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("thread_ts %v, want %v", got, want)
	}
}

func TestSummary(t *testing.T) {
	f := newFake(t)
	cfg := `{"credential":"team","channel":"C1","mode":"summary","text":"{{count}} rows, {{first.id}} to {{last.id}}"}`
	in := "{\"id\":1}\nnot json\n{\"id\":3}\n"
	code, out, errb := runSlack(t, f, withToken(t), cfg, in)
	if code != 0 || out != in || !reflect.DeepEqual(f.texts(), []string{"3 rows, 1 to 3"}) {
		t.Fatalf("exit %d, stdout %q, texts %q: %s", code, out, f.texts(), errb)
	}
	// The rows were passed on before the message failed.
	f = newFake(t, answer{200, `{"ok":false,"error":"channel_not_found"}`, ""})
	if code, out, _ := runSlack(t, f, withToken(t), cfg, "{\"id\":1}\n"); code != 1 || out != "{\"id\":1}\n" {
		t.Errorf("exit %d, stdout %q", code, out)
	}
	if code, _, errb := runSlack(t, newFake(t), withToken(t), cfg, "nope\n"); code != 1 || !strings.Contains(errb, "line 1") {
		t.Errorf("a first row that is not JSON: exit %d: %s", code, errb)
	}
}

func TestEmptyInput(t *testing.T) {
	for cfg, want := range map[string]int{
		`{"credential":"team","channel":"C1","text":"x"}`:                                               0,
		`{"credential":"team","channel":"C1","text":"{{count}}","mode":"summary"}`:                      0,
		`{"credential":"team","channel":"C1","text":"{{count}}","mode":"summary","sendWhenEmpty":true}`: 1,
	} {
		f := newFake(t)
		code, out, errb := runSlack(t, f, withToken(t), cfg, "")
		if code != 0 || out != "" || len(f.got) != want || want == 1 && f.texts()[0] != "0" {
			t.Errorf("%s: exit %d, stdout %q, %d messages: %s", cfg, code, out, len(f.got), errb)
		}
	}
}

// A stop ends the input as its end would: no summary of a part of it.
func TestStoppedSummaryNotSent(t *testing.T) {
	f := newFake(t)
	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	go func() {
		io.WriteString(pw, "{}\n")
		cancel()
		pw.Close()
	}()
	var out, errb bytes.Buffer
	code := run(ctx, options{configPath: rilltest.Config(t, `{"credential":"team","channel":"C1","text":"x","mode":"summary"}`),
		credentialsDir: withToken(t), transport: f}, pr, &out, &errb)
	if code != 0 || len(f.got) != 0 {
		t.Errorf("exit %d, %d messages: %s", code, len(f.got), errb.String())
	}
}

func TestRetries(t *testing.T) {
	limited := `{"ok":false,"error":"ratelimited"}`
	for name, tc := range map[string]struct {
		answers  []answer
		code, n  int
		wantText string
	}{
		"429":          {[]answer{{429, limited, "0"}, {429, "", ""}}, 0, 3, ""},
		"503":          {[]answer{{503, "busy", ""}, {503, "busy", ""}}, 0, 3, ""},
		"ratelimited":  {[]answer{{200, limited, ""}}, 0, 2, ""},
		"503 for ever": {[]answer{{503, "a", ""}, {503, "b", ""}, {503, "c", ""}}, 1, 3, "503"},
		"500":          {[]answer{{500, "oops", ""}}, 0, 2, ""},
		"502 then 504": {[]answer{{502, "", ""}, {504, "", ""}}, 0, 3, ""},
		"500 for ever": {[]answer{{500, "a", ""}, {500, "b", ""}, {502, "c", ""}}, 1, 3, "HTTP 502"},
		"400":          {[]answer{{400, "bad", ""}}, 1, 1, "400"},
		"redirect":     {[]answer{{302, "", ""}}, 1, 1, "302"},
	} {
		for auth, dir := range map[string]string{"token": withToken(t), "webhook": withHook(t)} {
			t.Run(name+" "+auth, func(t *testing.T) {
				if name == "ratelimited" && auth == "webhook" {
					t.Skip("an answer of the token API")
				}
				f := newFake(t, tc.answers...)
				code, out, errb := runSlack(t, f, dir, `{"credential":"team","channel":"C1","text":"x","maxRetries":2}`, "{}\n")
				if code != tc.code || len(f.got) != tc.n || !strings.Contains(errb, tc.wantText) || (out == "{}\n") != (code == 0) {
					t.Errorf("exit %d, %d requests, stdout %q: %s", code, len(f.got), out, errb)
				}
			})
		}
	}
}

// lossy loses the answers of the first n requests after the server took
// them: it waits for the client's timeout, or breaks the connection.
type lossy struct {
	f     *fake
	n     int
	hangs bool
}

func (l *lossy) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := l.f.RoundTrip(r)
	if err != nil || l.n == 0 {
		return resp, err
	}
	l.n--
	resp.Body.Close()
	if l.hangs {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return nil, fmt.Errorf("read from %s with %s: connection reset by peer", r.URL, r.Header.Get("Authorization"))
}

func TestLostAnswersRetried(t *testing.T) {
	for _, dir := range []string{withToken(t), withHook(t)} {
		for _, hangs := range []bool{true, false} {
			for lost, want := range map[int]int{1: 0, 9: 1} {
				l := &lossy{f: newFake(t), n: lost, hangs: hangs}
				var out, errb bytes.Buffer
				code := run(context.Background(), options{configPath: rilltest.Config(t, `{"credential":"team","channel":"C1","text":"x","maxRetries":2}`),
					credentialsDir: dir, retryWait: time.Millisecond, timeout: 200 * time.Millisecond, transport: l}, strings.NewReader("{}\n"), &out, &errb)
				tries := 2 + want // one lost answer, or all of maxRetries
				if code != want || len(l.f.got) != tries || (out.String() == "{}\n") != (code == 0) || strings.Contains(errb.String(), "SENTINEL") {
					t.Errorf("hangs %v, %d lost: exit %d, %d requests, stdout %q: %s", hangs, lost, code, len(l.f.got), out.String(), errb.String())
				}
				if code != 0 && !strings.Contains(errb.String(), "may have been posted") {
					t.Errorf("stderr %q", errb.String())
				}
			}
		}
	}
}

func TestRetryAfterIsWaited(t *testing.T) {
	f := newFake(t, answer{429, "", "1"})
	start := time.Now()
	code, _, errb := runSlack(t, f, withHook(t), `{"credential":"team","text":"x"}`, "{}\n")
	if d := time.Since(start); code != 0 || d < time.Second || d > 10*time.Second {
		t.Errorf("exit %d after %v: %s", code, d, errb)
	}
	for in, want := range map[string]time.Duration{"3": 3 * time.Second, "86400": maxRetryAfter, "": 5, "soon": 5, "-1": 5} {
		if got := retryWait(in, 5); got != want {
			t.Errorf("Retry-After %q: %v, want %v", in, got, want)
		}
	}
}

func TestDefaultRetries(t *testing.T) {
	var many []answer
	for range 20 {
		many = append(many, answer{503, "", ""})
	}
	f := newFake(t, many...)
	if code, _, _ := runSlack(t, f, withToken(t), `{"credential":"team","channel":"C1","text":"x"}`, "{}\n"); code != 1 || len(f.got) != 6 {
		t.Errorf("exit %d, %d requests, want 6", code, len(f.got))
	}
}

func TestSlackErrors(t *testing.T) {
	for code, hint := range map[string]string{
		"channel_not_found": "invite", "not_in_channel": "invite", "invalid_auth": "token", "missing_scope": "chat:write",
		"some_new_error": "",
	} {
		f := newFake(t, answer{}, answer{})
		f.answers = []answer{{200, `{"ok":true,"ts":"1"}`, ""}, {200, `{"ok":false,"error":"` + code + `"}`, ""}}
		exit, out, errb := runSlack(t, f, withToken(t), `{"credential":"team","channel":"C1","text":"x"}`, "{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n")
		if exit != 1 || len(f.got) != 2 || out != "{\"a\":1}\n" || !strings.Contains(errb, "line 2") ||
			!strings.Contains(errb, code) || !strings.Contains(errb, hint) || strings.Count(errb, "\n") != 1 {
			t.Errorf("%s: exit %d, %d requests, stdout %q: %s", code, exit, len(f.got), out, errb)
		}
	}
	f := newFake(t, answer{200, `{"ok":false,"error":"invalid_blocks","response_metadata":{"messages":["[ERROR] must provide a string"]}}`, ""})
	if _, _, errb := runSlack(t, f, withToken(t), `{"credential":"team","channel":"C1","text":"x"}`, "{}\n"); !strings.Contains(errb, "must provide a string") {
		t.Errorf("details: %s", errb)
	}
	for body, want := range map[string]string{"no_service": "webhook", "invalid_payload": "invalid_payload", "<html>": "<html>"} {
		f := newFake(t, answer{404, body, ""})
		if code, _, errb := runSlack(t, f, withHook(t), `{"credential":"team","text":"x"}`, "{}\n"); code != 1 || len(f.got) != 1 || !strings.Contains(errb, want) || !strings.Contains(errb, "404") {
			t.Errorf("%s: exit %d: %s", body, code, errb)
		}
	}
	// Something that is not Slack's answer is not an accepted message.
	for _, dir := range []string{withToken(t), withHook(t)} {
		f := newFake(t, answer{200, "<html>login</html>", ""})
		if code, out, _ := runSlack(t, f, dir, `{"credential":"team","channel":"C1","text":"x"}`, "{}\n"); code != 1 || out != "" {
			t.Errorf("exit %d, stdout %q", code, out)
		}
	}
}

func TestLongText(t *testing.T) {
	cfg := `{"credential":"team","channel":"C1","text":"{{t}}"}`
	f := newFake(t)
	in := `{"t":"` + strings.Repeat("é", maxText) + `"}` + "\n"
	if code, _, errb := runSlack(t, f, withToken(t), cfg, in); code != 0 {
		t.Errorf("at the limit: exit %d: %s", code, errb)
	}
	f = newFake(t)
	in = `{"t":"` + strings.Repeat("é", maxText+1) + `"}` + "\n"
	if code, _, errb := runSlack(t, f, withToken(t), cfg, in); code != 1 || len(f.got) != 0 || !strings.Contains(errb, "40001") || len(errb) > 400 {
		t.Errorf("over it: exit %d, %d requests: %.400s", code, len(f.got), errb)
	}
	f = newFake(t, answer{200, `{"ok":true,"ts":"1","warning":"message_truncated"}`, ""})
	if code, _, errb := runSlack(t, f, withToken(t), cfg, `{"t":"x"}`+"\n"); code != 0 || !strings.Contains(errb, "message_truncated") {
		t.Errorf("Slack's warning: exit %d: %s", code, errb)
	}
}

type failing struct {
	err error
	n   *int
}

func (f failing) RoundTrip(*http.Request) (*http.Response, error) { *f.n++; return nil, f.err }

// Errors of the transport and answers that quote a secret are logged
// without it; runSlack looks for the sentinel.
func TestSecretsScrubbed(t *testing.T) {
	cfg := `{"credential":"team","channel":"C1","text":"x","maxRetries":1}`
	long := strings.Repeat("y", errorSnippet-10)
	for _, dir := range []string{withToken(t), withHook(t)} {
		for _, s := range []string{token, hook, url.QueryEscape(hook), "/services/T000/B000/SENTINELhookvalue", "SENTINELhookvalue", long + token, long + hook} {
			if dir2 := dir; strings.Contains(s, "xoxb") == strings.Contains(filesIn(t, dir2), "webhookUrl") {
				continue // the other way's secret
			}
			for _, tc := range []struct {
				err error
				n   int
			}{
				{fmt.Errorf("broken: %s", s), 2},
				{&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused " + s)}, 2},
			} {
				var n int
				code, _, errb := runSlack(t, failing{tc.err, &n}, dir, cfg, "{}\n")
				if code != 1 || n != tc.n {
					t.Errorf("exit %d, %d tries, want %d: %s", code, n, tc.n, errb)
				}
			}
			q, _ := json.Marshal(s)
			for _, a := range []answer{{400, s, ""}, {200, s, ""}, {200, `{"ok":false,"error":` + string(q) + `}`, ""}, {200, `{"ok":true,"ts":"1","warning":` + string(q) + `}`, ""}} {
				runSlack(t, newFake(t, a), dir, cfg, "{}\n")
			}
		}
	}
}

func filesIn(t *testing.T, dir string) string {
	es, err := os.ReadDir(filepath.Join(dir, "team"))
	must(t, err)
	var s string
	for _, e := range es {
		s += e.Name()
	}
	return s
}

// The environment, which the author of a Pipeline sets, cannot name an
// authority to trust. (macOS does not read these variables, so the test looks
// at them and not at a connection.)
func TestEnvironmentCannotChooseAuthorities(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "/x")
	t.Setenv("SSL_CERT_DIR", "/x")
	runSlack(t, nil, t.TempDir(), `{}`, "")
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
