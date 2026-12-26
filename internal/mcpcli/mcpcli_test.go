package mcpcli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/internal/console/api"
	"runnel.stream/runnel/internal/console/mcptools"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/local/localtest"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

func init() { log.SetLogger(logr.Discard()) }

// fakeForwarder hands out the addresses addr returns, counting calls.
// Each forward's Done closes on stop; when ends is set, the n-th forward's
// Done closes when ends(n) returns true.
type fakeForwarder struct {
	mu    sync.Mutex
	n     int
	addr  func(n int) (string, error)
	stops int
	ends  []func() // close each forward's Done, once
}

func (f *fakeForwarder) Open(context.Context) (consolecli.Forward, error) {
	f.mu.Lock()
	f.n++
	n := f.n
	f.mu.Unlock()
	a, err := f.addr(n)
	if err != nil {
		return consolecli.Forward{}, err
	}
	done := make(chan struct{})
	var once sync.Once
	end := func() { once.Do(func() { close(done) }) }
	f.mu.Lock()
	f.ends = append(f.ends, end)
	f.mu.Unlock()
	return consolecli.Forward{Addr: a, Done: done, Stop: func() {
		f.mu.Lock()
		f.stops++
		f.mu.Unlock()
		end()
	}}, nil
}

// end closes the n-th forward's Done, as a lost connection to the pod
// does.
func (f *fakeForwarder) end(n int) {
	f.mu.Lock()
	end := f.ends[n-1]
	f.mu.Unlock()
	end()
}

// The pod goes away between messages; its forward reports it (Done). As
// with a real kube port-forward, the local listener still accepts and
// reads the next request, then closes without an answer. The bridge sees
// Done and reopens before writing, so the tools/call never reaches the
// dead forward and succeeds over the new one, sent once.
func TestBridgeReopensAnEndedForwardBeforeWriting(t *testing.T) {
	var mu sync.Mutex
	var aHits []string
	podGone := false
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var m rpc
		_ = json.Unmarshal(b, &m)
		mu.Lock()
		aHits = append(aHits, m.Method)
		gone := podGone
		mu.Unlock()
		if gone {
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				conn.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"jsonrpc":"2.0","id":`+string(m.ID)+`,"result":{"protocolVersion":"2025-06-18"}}`)
	}))
	defer a.Close()
	bsrv := newUpstream(t)
	fw := &fakeForwarder{addr: func(n int) (string, error) {
		if n == 1 {
			return hostOf(a.URL), nil
		}
		return hostOf(bsrv.URL), nil
	}}
	br := &Bridge{Forwarder: fw, Token: staticToken("tok")}
	pr, pw := io.Pipe()
	var out syncBuffer
	done := make(chan error, 1)
	go func() { done <- br.Serve(context.Background(), pr, &out) }()

	io.WriteString(pw, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`+"\n")
	out.waitLines(t, 1)
	mu.Lock()
	podGone = true
	mu.Unlock()
	fw.end(1)
	io.WriteString(pw, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"start_run"}}`+"\n")
	pw.Close()
	require.NoError(t, <-done)

	require.Equal(t, []string{
		`{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","id":2,"result":{"method":"tools/call"}}`,
	}, out.lines())
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"initialize"}, aHits, "nothing was written into the ended forward")
	require.Equal(t, []string{"tools/call"}, bsrv.methods(), "the tools/call was sent once")
	require.Equal(t, 2, fw.calls())
}

func (f *fakeForwarder) calls() int { f.mu.Lock(); defer f.mu.Unlock(); return f.n }

func fixed(addr string) *fakeForwarder {
	return &fakeForwarder{addr: func(int) (string, error) { return addr, nil }}
}

func hostOf(u string) string { return strings.TrimPrefix(u, "http://") }

func staticToken(tok string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) { return tok, nil }
}

// rpc is the id and method of a JSON-RPC message.
type rpc struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
}

// upstream mimics the console's /mcp: token "tok", initialize answers a
// protocol version, notifications get 202, tools/list answers an event
// stream and everything else JSON. It records each request.
type upstream struct {
	*httptest.Server
	mu   sync.Mutex
	reqs []*http.Request
	msgs []rpc
}

func newUpstream(t *testing.T) *upstream {
	u := &upstream{}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var m rpc
		_ = json.Unmarshal(b, &m)
		u.mu.Lock()
		u.reqs = append(u.reqs, r.Clone(context.Background()))
		u.msgs = append(u.msgs, m)
		u.mu.Unlock()
		switch {
		case r.URL.Path != "/mcp":
			http.NotFound(w, r)
		case r.Header.Get("Authorization") != "Bearer tok":
			http.Error(w, "unauthorised", http.StatusUnauthorized)
		case m.ID == nil:
			w.WriteHeader(http.StatusAccepted)
		case m.Method == "initialize":
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"jsonrpc":"2.0","id":`+string(m.ID)+`,
				"result":{"protocolVersion":"2025-06-18"}}`)
		case m.Method == "tools/list":
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":"+string(m.ID)+",\"result\":{\"tools\":[]}}\n\n")
		case m.Method == "forbidden":
			http.Error(w, "forbidden: host", http.StatusForbidden)
		default:
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"jsonrpc":"2.0","id":`+string(m.ID)+`,"result":{"method":"`+m.Method+`"}}`)
		}
	}))
	t.Cleanup(u.Close)
	return u
}

func (u *upstream) methods() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	var out []string
	for _, m := range u.msgs {
		out = append(out, m.Method)
	}
	return out
}

func serve(t *testing.T, b *Bridge, in string) []string {
	t.Helper()
	var out bytes.Buffer
	require.NoError(t, b.Serve(context.Background(), strings.NewReader(in), &out))
	s := strings.TrimSpace(out.String())
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func lines(msgs ...string) string { return strings.Join(msgs, "\n") + "\n" }

func TestBridgeRoundTrip(t *testing.T) {
	u := newUpstream(t)
	fw := fixed(hostOf(u.URL))
	b := &Bridge{Forwarder: fw, Token: staticToken("tok")}
	out := serve(t, b, lines(
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		``,
		`{"jsonrpc":"2.0","id":"two","method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_projects","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"forbidden"}`,
	))
	require.Equal(t, []string{
		`{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","id":"two","result":{"tools":[]}}`,
		`{"jsonrpc":"2.0","id":3,"result":{"method":"tools/call"}}`,
	}, out[:3])
	require.Len(t, out, 4)
	require.Contains(t, out[3], `"id":4`)
	require.Contains(t, out[3], `"error"`)
	require.Contains(t, out[3], "forbidden: host")

	require.Equal(t, []string{"initialize", "notifications/initialized", "tools/list", "tools/call", "forbidden"}, u.methods())
	require.Equal(t, 1, fw.calls(), "one forward for the session")
	for i, r := range u.reqs {
		require.Equal(t, http.MethodPost, r.Method)
		require.Equal(t, "Bearer tok", r.Header.Get("Authorization"), "request %d", i)
		require.Equal(t, "application/json", r.Header.Get("Content-Type"))
		require.Equal(t, "application/json, text/event-stream", r.Header.Get("Accept"))
		require.Equal(t, hostOf(u.URL), r.Host, "Host is the forward's loopback address")
		require.Empty(t, r.Header.Get("Origin"))
		require.Empty(t, r.Header.Get("Sec-Fetch-Site"))
	}
	require.Empty(t, u.reqs[0].Header.Get("Mcp-Protocol-Version"))
	for _, r := range u.reqs[1:] {
		require.Equal(t, "2025-06-18", r.Header.Get("Mcp-Protocol-Version"))
	}
}

// deadAddr is a loopback address nothing listens on.
func deadAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	a := l.Addr().String()
	l.Close()
	return a
}

// Review Focus 4: the forward drops mid-session (the console pod
// restarts). The next call reopens the forward and succeeds; a call whose
// response was cut off gets a JSON-RPC error and is not resent.
func TestBridgeReconnectsWhenTheForwardDrops(t *testing.T) {
	t.Run("ported: a dead forward is reopened once", func(t *testing.T) {
		ok := newUpstream(t)
		dead := deadAddr(t)
		fw := &fakeForwarder{addr: func(n int) (string, error) {
			if n == 1 {
				return dead, nil
			}
			return hostOf(ok.URL), nil
		}}
		out := serve(t, &Bridge{Forwarder: fw, Token: staticToken("tok")}, lines(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		require.Equal(t, 2, fw.calls())
		require.Equal(t, []string{`{"jsonrpc":"2.0","id":1,"result":{"method":"ping"}}`}, out)
	})

	t.Run("mid-session pod restart", func(t *testing.T) {
		a, bsrv := newUpstream(t), newUpstream(t)
		fw := &fakeForwarder{addr: func(n int) (string, error) {
			if n == 1 {
				return hostOf(a.URL), nil
			}
			return hostOf(bsrv.URL), nil
		}}
		br := &Bridge{Forwarder: fw, Token: staticToken("tok")}
		pr, pw := io.Pipe()
		var out syncBuffer
		done := make(chan error, 1)
		go func() { done <- br.Serve(context.Background(), pr, &out) }()

		io.WriteString(pw, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`+"\n")
		out.waitLines(t, 1)
		a.CloseClientConnections()
		a.Close() // the pod is gone; its forward with it
		io.WriteString(pw, `{"jsonrpc":"2.0","id":2,"method":"tools/call"}`+"\n")
		pw.Close()
		require.NoError(t, <-done)
		got := out.lines()
		require.Equal(t, []string{
			`{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18"}}`,
			`{"jsonrpc":"2.0","id":2,"result":{"method":"tools/call"}}`,
		}, got)
		require.Equal(t, 2, fw.calls())
		require.Equal(t, []string{"tools/call"}, bsrv.methods())
		require.Equal(t, "2025-06-18", bsrv.reqs[0].Header.Get("Mcp-Protocol-Version"), "the version survives the reconnect")
	})

	t.Run("in-flight response cut off: error, not resent, next call reconnects", func(t *testing.T) {
		var hits atomic.Int32
		cut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			io.Copy(io.Discard, r.Body)
			conn, rw, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			rw.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{\"jsonrpc\":")
			rw.Flush()
			conn.Close()
		}))
		defer cut.Close()
		good := newUpstream(t)
		fw := &fakeForwarder{addr: func(n int) (string, error) {
			if n == 1 {
				return hostOf(cut.URL), nil
			}
			return hostOf(good.URL), nil
		}}
		out := serve(t, &Bridge{Forwarder: fw, Token: staticToken("tok")}, lines(
			`{"jsonrpc":"2.0","id":7,"method":"tools/call"}`,
			`{"jsonrpc":"2.0","id":8,"method":"tools/call"}`,
		))
		require.Len(t, out, 2)
		require.EqualValues(t, 1, hits.Load(), "a call whose response had started is never resent")
		e := parseRPCError(t, out[0])
		require.Equal(t, "7", string(e.ID))
		require.Equal(t, -32000, e.Error.Code)
		require.Contains(t, e.Error.Message, "runnel console")
		require.Equal(t, `{"jsonrpc":"2.0","id":8,"result":{"method":"tools/call"}}`, out[1])
		require.Equal(t, 2, fw.calls())
	})
}

type rpcErr struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func parseRPCError(t *testing.T, line string) rpcErr {
	t.Helper()
	var e rpcErr
	require.NoError(t, json.Unmarshal([]byte(line), &e), line)
	require.Equal(t, "2.0", e.JSONRPC)
	require.NotZero(t, e.Error.Code, line)
	return e
}

func TestBridgeTransportErrorIsJSONRPCError(t *testing.T) {
	t.Run("nothing listens", func(t *testing.T) {
		fw := fixed(deadAddr(t))
		out := serve(t, &Bridge{Forwarder: fw, Token: staticToken("tok")}, lines(
			`{"jsonrpc":"2.0","id":"a","method":"tools/call"}`,
			`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		))
		require.Len(t, out, 1, "a notification gets no answer, even an error")
		e := parseRPCError(t, out[0])
		require.Equal(t, `"a"`, string(e.ID))
		require.Equal(t, -32000, e.Error.Code)
		require.True(t, strings.HasPrefix(e.Error.Message, "runnel console unreachable: "), e.Error.Message)
		require.Equal(t, 4, fw.calls(), "each message reopens the forward once")
	})
	t.Run("the forward cannot open", func(t *testing.T) {
		fw := &fakeForwarder{addr: func(int) (string, error) {
			return "", errors.New("no ready console pod in namespace runnel-system")
		}}
		out := serve(t, &Bridge{Forwarder: fw, Token: staticToken("tok")}, lines(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		e := parseRPCError(t, out[0])
		require.Equal(t, -32000, e.Error.Code)
		require.Equal(t, "runnel console unreachable: no ready console pod in namespace runnel-system", e.Error.Message)
		require.Equal(t, 2, fw.calls())
	})
	t.Run("a timeout is not resent", func(t *testing.T) {
		var hits atomic.Int32
		release := make(chan struct{})
		slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer slow.Close()
		defer close(release)
		fw := fixed(hostOf(slow.URL))
		b := &Bridge{Forwarder: fw, Token: staticToken("tok"), Client: &http.Client{Timeout: 200 * time.Millisecond}}
		out := serve(t, b, lines(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`))
		e := parseRPCError(t, out[0])
		require.Equal(t, -32000, e.Error.Code)
		require.EqualValues(t, 1, hits.Load(), "a write that may be in progress is not sent twice")
	})
	t.Run("not JSON", func(t *testing.T) {
		u := newUpstream(t)
		out := serve(t, &Bridge{Forwarder: fixed(hostOf(u.URL)), Token: staticToken("tok")}, lines(`{"jsonrpc":`))
		e := parseRPCError(t, out[0])
		require.Equal(t, "null", string(e.ID))
		require.Equal(t, -32700, e.Error.Code)
		require.Empty(t, u.methods())

		// A top-level id before the error is found and used.
		out = serve(t, &Bridge{Forwarder: fixed(hostOf(u.URL)), Token: staticToken("tok")}, lines(
			`{"jsonrpc":"2.0","params":{"id":"inner","a":[1,{"id":2}]},"id":"outer","method":`,
			`{"jsonrpc":"2.0","params":{"id":"inner"},"method":`,
		))
		require.Len(t, out, 2)
		require.Equal(t, `"outer"`, string(parseRPCError(t, out[0]).ID))
		require.Equal(t, "null", string(parseRPCError(t, out[1]).ID), "a nested id is not the message's")
		require.Empty(t, u.methods())
	})
}

func TestSniffID(t *testing.T) {
	for in, want := range map[string]string{
		`{"id":1,`:                            `1`,
		`{"id":-2.5e3}x`:                      `-2.5e3`,
		`{"a":"id","id":"x\"y"`:               `"x\"y"`,
		`{"a":{"id":1},"b":[{"id":2}],"id":3`: `3`,
		`{"id":null,`:                         ``,
		`{"id":{"x":1}}`:                      ``,
		`[{"id":1}]`:                          ``,
		`{"a":1}`:                             ``,
		`not json`:                            ``,
	} {
		require.Equal(t, want, string(sniffID([]byte(in), false)), in)
	}

	// A number that ends exactly at the cut may be the start of a longer
	// one: no id. One that ends before it, or a string, is kept.
	pad := `{"a":"` + strings.Repeat("x", sniffMax) + `"}`
	for in, want := range map[string]string{
		`{"id":12`:       ``,
		`{"id":12,`:      `12`,
		`{"id":"12`:      ``,
		`{"id":"12"`:     `"12"`,
		`{"x":1,"id":-3`: ``,
	} {
		require.Equal(t, want, string(sniffID([]byte(in), true)), in)
	}
	// Cut by sniffID itself: an id whose digits run to byte sniffMax.
	head := `{"id":`
	long := head + strings.Repeat("1", sniffMax-len(head)) + `9,"method":"x"}`
	require.Empty(t, string(sniffID([]byte(long), false)), "cut inside the number")
	require.Empty(t, string(sniffID([]byte(pad), false)))
	short := `{"id":7,"p":"` + strings.Repeat("x", sniffMax) + `"}`
	require.Equal(t, "7", string(sniffID([]byte(short), false)))
}

func TestExactMethod(t *testing.T) {
	for in, want := range map[string]string{
		`{"method":"ping"}`:                       "ping",
		`{"method":"tools/call","id":1}`:          "tools/call",
		`{"Method":"ping"}`:                       "-",
		`{"METHOD":"ping"}`:                       "-",
		`{"method":"ping","Method":"tools/call"}`: "-",
		`{"method":1}`:                            "-",
		`{"id":1,"result":{}}`:                    "-",
		`[{"method":"ping"}]`:                     "-",
	} {
		got, ok := exactMethod([]byte(in))
		if !ok {
			got = "-"
		}
		require.Equal(t, want, got, in)
	}
}

// Resending after a write is opt-in: a message whose method is only in a
// case-variant key, or is ambiguous, and a batch are each sent once and
// never again; a plain ping is resent.
func TestBridgeResendIsOptIn(t *testing.T) {
	var mu sync.Mutex
	var hits []string
	hangUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		hits = append(hits, string(b))
		mu.Unlock()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	defer hangUp.Close()
	msgs := []string{
		`{"jsonrpc":"2.0","id":1,"METHOD":"tools/call","params":{"name":"start_run"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping","Method":"tools/call","params":{"name":"start_run"}}`,
		`[{"jsonrpc":"2.0","id":3,"method":"ping"}]`,
		`{"jsonrpc":"2.0","id":4,"method":"ping"}`,
	}
	out := serve(t, &Bridge{Forwarder: fixed(hostOf(hangUp.URL)), Token: staticToken("tok")}, lines(msgs...))
	require.Len(t, out, 3, "the batch has no id to answer")
	for i, id := range []string{"1", "2"} {
		e := parseRPCError(t, out[i])
		require.Equal(t, id, string(e.ID))
		require.Contains(t, e.Error.Message, "may have received this call")
	}
	e := parseRPCError(t, out[2])
	require.Equal(t, "4", string(e.ID))
	require.Contains(t, e.Error.Message, "unreachable")
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{msgs[0], msgs[1], msgs[2], msgs[3], msgs[3]}, hits, "only the ping was resent")
}

// A request written in full that gets no answer (the pod died after
// reading it): a tools/call may have run, so it is not resent and the
// agent is told to check; any other method is resent.
func TestBridgeWrittenWithoutAnswer(t *testing.T) {
	var mu sync.Mutex
	var hits []string
	hangUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body) // the whole request arrives
		var m rpc
		_ = json.Unmarshal(b, &m)
		mu.Lock()
		hits = append(hits, m.Method)
		mu.Unlock()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close() // no answer at all
		}
	}))
	defer hangUp.Close()
	good := newUpstream(t)
	fw := &fakeForwarder{addr: func(n int) (string, error) {
		if n <= 2 { // the tools/call, then the ping's first try
			return hostOf(hangUp.URL), nil
		}
		return hostOf(good.URL), nil
	}}
	out := serve(t, &Bridge{Forwarder: fw, Token: staticToken("tok")}, lines(
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"start_run"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
	))
	require.Len(t, out, 2)
	e := parseRPCError(t, out[0])
	require.Equal(t, "1", string(e.ID))
	require.Equal(t, -32000, e.Error.Code)
	require.True(t, strings.HasPrefix(e.Error.Message, "runnel console may have received this call; check its result before retrying: "), e.Error.Message)
	require.Equal(t, `{"jsonrpc":"2.0","id":2,"result":{"method":"ping"}}`, out[1])
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"tools/call", "ping"}, hits, "the tools/call reached the console exactly once; the ping was resent")
	require.Equal(t, []string{"ping"}, good.methods())
	require.Equal(t, 3, fw.calls(), "the forward was dropped after the tools/call and reopened for the ping's resend")
}

// blockingForwarder never opens: it waits for its context to end.
type blockingForwarder struct{ n atomic.Int32 }

func (f *blockingForwarder) Open(ctx context.Context) (consolecli.Forward, error) {
	f.n.Add(1)
	<-ctx.Done()
	return consolecli.Forward{}, ctx.Err()
}

// An unreachable API server makes Forward hang; each message gets an
// error within the forward timeout, not a hang.
func TestBridgeForwardTimeout(t *testing.T) {
	fw := &blockingForwarder{}
	b := &Bridge{Forwarder: fw, Token: staticToken("tok"), ForwardTimeout: 100 * time.Millisecond}
	start := time.Now()
	out := serve(t, b, lines(
		`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
	))
	require.Less(t, time.Since(start), 5*time.Second)
	require.Len(t, out, 2)
	for i, l := range out {
		e := parseRPCError(t, l)
		require.Equal(t, fmt.Sprint(i+1), string(e.ID))
		require.Equal(t, -32000, e.Error.Code)
		require.Contains(t, e.Error.Message, "runnel console unreachable: the port-forward did not open within 100ms")
	}
	require.EqualValues(t, 2, fw.n.Load(), "a timed-out forward is not retried for the same message")
}

func TestBridgeNotificationNoResponse(t *testing.T) {
	u := newUpstream(t)
	out := serve(t, &Bridge{Forwarder: fixed(hostOf(u.URL)), Token: staticToken("tok")}, lines(
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}`,
	))
	require.Empty(t, out)
	require.Equal(t, []string{"notifications/initialized", "notifications/cancelled"}, u.methods())
}

func TestBridgeMessageTooLarge(t *testing.T) {
	u := newUpstream(t)
	big := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"x":"` + strings.Repeat("a", maxMessage) + `"}}`
	// The id comes after the first 4 KiB: not found, so null.
	late := `{"jsonrpc":"2.0","method":"tools/call","params":{"x":"` + strings.Repeat("a", maxMessage) + `"},"id":9}`
	out := serve(t, &Bridge{Forwarder: fixed(hostOf(u.URL)), Token: staticToken("tok")}, lines(
		big,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		late,
	))
	require.Len(t, out, 3)
	e := parseRPCError(t, out[0])
	require.Equal(t, "1", string(e.ID), "the id in the first 4 KiB answers the oversized message")
	require.Equal(t, -32600, e.Error.Code)
	require.Contains(t, e.Error.Message, "8 MiB")
	require.Equal(t, `{"jsonrpc":"2.0","id":2,"result":{"method":"ping"}}`, out[1])
	e = parseRPCError(t, out[2])
	require.Equal(t, "null", string(e.ID))
	require.Equal(t, -32600, e.Error.Code)
	require.Equal(t, []string{"ping"}, u.methods(), "the oversized message never reaches the console")

	// Just under the cap passes.
	u2 := newUpstream(t)
	fit := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"x":"`
	fit += strings.Repeat("a", maxMessage-len(fit)-len(`"}}`)) + `"}}`
	require.Len(t, fit, maxMessage)
	out = serve(t, &Bridge{Forwarder: fixed(hostOf(u2.URL)), Token: staticToken("tok")}, lines(fit))
	require.Equal(t, []string{`{"jsonrpc":"2.0","id":3,"result":{"method":"tools/call"}}`}, out)
}

// The console's token rotates: an upstream 401 re-reads the Secret once
// and resends that message once.
func TestBridgeTokenRotation(t *testing.T) {
	u := newUpstream(t)
	var reads atomic.Int32
	tokens := []string{"old", "tok"}
	b := &Bridge{Forwarder: fixed(hostOf(u.URL)), Token: func(context.Context) (string, error) {
		n := reads.Add(1)
		return tokens[min(int(n), len(tokens))-1], nil
	}}
	out := serve(t, b, lines(
		`{"jsonrpc":"2.0","id":1,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
	))
	require.Equal(t, []string{
		`{"jsonrpc":"2.0","id":1,"result":{"method":"ping"}}`,
		`{"jsonrpc":"2.0","id":2,"result":{"method":"ping"}}`,
	}, out)
	require.EqualValues(t, 2, reads.Load(), "read at start and once on the 401")

	// A token that stays wrong: one re-read per message, then an error.
	reads.Store(0)
	b = &Bridge{Forwarder: fixed(hostOf(u.URL)), Token: func(context.Context) (string, error) {
		reads.Add(1)
		return "wrong", nil
	}}
	out = serve(t, b, lines(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	e := parseRPCError(t, out[0])
	require.Contains(t, e.Error.Message, "401")
	require.NotContains(t, e.Error.Message, "wrong")
	require.EqualValues(t, 2, reads.Load())

	// No token at start: Serve fails before reading stdin.
	b = &Bridge{Forwarder: fixed(hostOf(u.URL)), Token: func(context.Context) (string, error) {
		return "", errors.New("the Secret runnel-system/runnel-console is missing")
	}}
	err := b.Serve(context.Background(), strings.NewReader(""), io.Discard)
	require.ErrorContains(t, err, "runnel-console")
}

// The bridge against the real console: guarded server, /mcp, token read
// from the envtest Secret through an explicit kubeconfig. KUBECONFIG and
// HOME point at a poisoned kubeconfig the bridge must never use.
func TestBridgeNeverReadsDefaultKubeconfigInTests(t *testing.T) {
	poison := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(poison, []byte(`apiVersion: v1
kind: Config
clusters: [{name: poisoned, cluster: {server: "https://127.0.0.1:1"}}]
users: [{name: poisoned, user: {}}]
contexts: [{name: poisoned, context: {cluster: poisoned, user: poisoned}}]
current-context: poisoned
`), 0o600))
	t.Setenv("KUBECONFIG", poison)
	t.Setenv("HOME", t.TempDir())

	cfg, c := envtest.Start(t)
	kc := envtest.WriteKubeconfig(t, cfg)
	ctx := context.Background()
	const token = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	require.NoError(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: names.SystemNamespace, Name: names.ConsoleTokenSecret},
		Data:       map[string][]byte{names.ConsoleTokenKey: []byte(token + "\n")},
	}))

	cs, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(token), 0o600))
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: c})
	api.Register(s, api.Config{Client: c, Reader: c, Pods: cs.CoreV1()})
	mcptools.Register(s)
	console := httptest.NewServer(s.Handler())
	defer console.Close()

	fw := fixed(hostOf(console.URL))
	var gotHost string
	old := newForwarder
	newForwarder = func(rc *rest.Config, _ bool) consolecli.Opener { gotHost = rc.Host; return fw }
	defer func() { newForwarder = old }()

	in := lines(
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_projects","arguments":{}}}`,
	)
	var stdout, stderr bytes.Buffer
	code := Main([]string{"--kubeconfig", kc}, strings.NewReader(in), &stdout, &stderr)
	require.Equal(t, 0, code, stderr.String())
	require.Equal(t, "runnel mcp: context envtest (cluster "+cfg.Host+")\n", stderr.String())
	require.Equal(t, cfg.Host, gotHost)
	require.NotContains(t, stdout.String(), token)

	out := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	require.Len(t, out, 3, stdout.String())
	require.Contains(t, out[0], `"protocolVersion"`)
	require.Contains(t, out[1], `"list_projects"`)
	require.Contains(t, out[1], `"apply_pipeline"`)
	require.Contains(t, out[2], `"id":3`)
	require.NotContains(t, out[2], `"error"`)
	for _, l := range out {
		require.True(t, json.Valid([]byte(l)), l)
	}
}

func TestMainUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, Main([]string{"--help"}, strings.NewReader(""), &stdout, &stderr))
	require.Contains(t, stdout.String(), "--kubeconfig")
	require.Contains(t, stdout.String(), "--context")

	for _, args := range [][]string{{"--bogus"}, {"extra"}} {
		stdout.Reset()
		stderr.Reset()
		require.Equal(t, 2, Main(args, strings.NewReader(""), &stdout, &stderr), args)
		require.Empty(t, stdout.String(), "stdout carries only protocol lines")
		require.Contains(t, stderr.String(), "runnel mcp:")
	}

	stdout.Reset()
	stderr.Reset()
	code := Main([]string{"--kubeconfig", filepath.Join(t.TempDir(), "missing"), "--context", "x"}, strings.NewReader(""), &stdout, &stderr)
	require.Equal(t, 1, code)
	require.Empty(t, stdout.String())
	require.Contains(t, stderr.String(), "runnel mcp:")
}

// syncBuffer is a goroutine-safe output buffer that can wait for lines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) lines() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	sc := bufio.NewScanner(bytes.NewReader(s.buf.Bytes()))
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	return out
}

func (s *syncBuffer) waitLines(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(s.lines()) >= n }, 5*time.Second, 5*time.Millisecond)
}

func TestLocalFlag(t *testing.T) {
	localtest.CheckFlags(t, func(flags ...string) (int, string) {
		var out bytes.Buffer
		code := Main(flags, strings.NewReader(""), &out, &out)
		return code, out.String()
	})
}
