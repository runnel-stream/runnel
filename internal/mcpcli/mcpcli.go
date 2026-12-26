// Package mcpcli is `runnel mcp`: a stdio MCP server that a coding agent
// launches. It carries the agent's newline-delimited JSON-RPC to the
// console's /mcp endpoint in the cluster, through the same port-forward
// and bearer token as `runnel console` (package consolecli), and writes
// the console's answers back one per line.
//
// stdin and stdout are the protocol: it never prompts, stdout carries only
// JSON-RPC lines, and stderr gets one startup line naming the kubeconfig
// context plus fatal errors.
package mcpcli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/local"
)

// maxMessage caps one JSON-RPC message each way, a Pipeline YAML among
// them.
const maxMessage = 8 << 20

// messageTimeout bounds one message's round trip: a Bundle write waits up
// to 120 s for the applier and the operator.
const messageTimeout = 130 * time.Second

// JSON-RPC error codes the bridge answers with itself.
const (
	codeParse       = -32700
	codeInvalid     = -32600
	codeInternal    = -32603
	codeUnreachable = -32000
)

// Bridge carries JSON-RPC between an MCP client's stdio and the console's
// /mcp.
type Bridge struct {
	// Forwarder opens the connection to the console's loopback listener;
	// it is opened on the first message, and reopened before a message
	// when it has ended (its Done is closed) or after a failure.
	Forwarder consolecli.Opener
	// Token reads the console's bearer token: once at start, and once
	// more for a message the console answers 401 (the token rotated).
	Token func(context.Context) (string, error)
	// Client sends the messages; nil uses one with messageTimeout.
	Client *http.Client
	// ForwardTimeout bounds each Forward call; 0 is forwardTimeout.
	ForwardTimeout time.Duration
}

// forwardTimeout bounds opening the port-forward (listing the console's
// pods and the SPDY upgrade) so an unreachable API server fails the
// message instead of hanging it.
const forwardTimeout = 30 * time.Second

// mayHaveReceived reports a tools/call whose request reached the forward
// in full but got no answer: the console may be running it.
func mayHaveReceived(err error) *rpcError {
	return &rpcError{codeUnreachable, "runnel console may have received this call; check its result before retrying: " + errText(err)}
}

// rpcError is a JSON-RPC error the bridge reports for one message.
type rpcError struct {
	code int
	msg  string
}

func unreachable(err error) *rpcError {
	return &rpcError{codeUnreachable, "runnel console unreachable: " + errText(err)}
}

// session is one Serve's state.
type session struct {
	b       *Bridge
	hc      *http.Client
	token   string
	version string // Mcp-Protocol-Version, from the initialize answer
	addr    string // the open forward's host:port; "" when none
	stop    func()
	done    <-chan struct{} // the open forward's Done
}

// Serve reads the token, then carries messages from in to the console and
// its answers to out until in ends. Messages go one at a time, in order.
// A message not fully written is resent once over a reopened forward;
// so is one written without an answer, but only when its exact "method"
// key names a method other than tools/call (tools may not be idempotent;
// a batch is never resent once written). One whose answer had started, or that timed
// out, is not resent. A failed request gets a JSON-RPC error; a
// notification gets nothing.
func (b *Bridge) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	tok, err := b.Token(ctx)
	if err != nil {
		return err
	}
	s := &session{b: b, hc: b.Client, token: tok, stop: func() {}}
	if s.hc == nil {
		s.hc = &http.Client{Timeout: messageTimeout}
	}
	defer func() { s.stop() }()

	rd := bufio.NewReaderSize(in, 64<<10)
	for {
		line, err := readLine(rd)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if errors.Is(err, errTooLarge) {
			// line is the message's first bytes, enough to find its id.
			if err := writeError(out, sniffID(line, true), &rpcError{codeInvalid, "a message over 8 MiB: not sent"}); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if !json.Valid(line) {
			if err := writeError(out, sniffID(line, false), &rpcError{codeParse, "not a JSON message"}); err != nil {
				return err
			}
			continue
		}
		var m struct {
			ID json.RawMessage `json:"id"`
		}
		_ = json.Unmarshal(line, &m)
		method, hasMethod := exactMethod(line)
		// Resending a message written without an answer is opt-in: only a
		// request or notification whose method is known and is not a
		// tools/call (tools may not be idempotent). A batch, a response or a
		// message whose method is unclear is never resent once written.
		resend := hasMethod && method != "tools/call"
		msgs, rerr := s.exchange(ctx, line, resend)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if rerr != nil {
			if m.ID != nil {
				if err := writeError(out, m.ID, rerr); err != nil {
					return err
				}
			}
			continue
		}
		for _, msg := range msgs {
			if method == "initialize" {
				var r struct {
					Result struct {
						ProtocolVersion string `json:"protocolVersion"`
					} `json:"result"`
				}
				if json.Unmarshal(msg, &r) == nil && r.Result.ProtocolVersion != "" {
					s.version = r.Result.ProtocolVersion
				}
			}
			var c bytes.Buffer
			if json.Compact(&c, msg) != nil {
				if m.ID != nil {
					if err := writeError(out, m.ID, &rpcError{codeInternal, "runnel console sent an answer that is not JSON"}); err != nil {
						return err
					}
				}
				continue
			}
			c.WriteByte('\n')
			if _, err := out.Write(c.Bytes()); err != nil {
				return err
			}
		}
	}
}

// exchange sends one message and returns the JSON-RPC messages of the
// answer. A 401 re-reads the token once and resends.
func (s *session) exchange(ctx context.Context, line []byte, resend bool) ([][]byte, *rpcError) {
	resp, rerr := s.send(ctx, line, resend)
	if rerr != nil {
		return nil, rerr
	}
	if resp.StatusCode == http.StatusUnauthorized {
		drain(resp)
		tok, err := s.b.Token(ctx)
		if err != nil {
			return nil, &rpcError{codeInternal, "runnel console refused the token; reading it again failed: " + errText(err)}
		}
		s.token = tok
		if resp, rerr = s.send(ctx, line, resend); rerr != nil {
			return nil, rerr
		}
	}
	msgs, err := responseMessages(resp)
	if err != nil {
		var cut *cutError
		if errors.As(err, &cut) {
			s.drop() // the forward broke mid-answer; the next message reopens it
			return nil, unreachable(cut.err)
		}
		return nil, &rpcError{codeInternal, errText(err)}
	}
	return msgs, nil
}

// send POSTs line to the console's /mcp. When the forward cannot open, or
// the request was not fully written, it reopens the forward and resends
// once. A request written in full without an answer is resent once too
// only when resend says so (see Serve): a tools/call may be running in the
// console, and a tool such as start_run is not idempotent. A timeout is
// not resent (the console may be carrying the message out); nor is a
// Forward that timed out.
func (s *session) send(ctx context.Context, line []byte, resend bool) (*http.Response, *rpcError) {
	var last error
	for try := 0; try < 2; try++ {
		if s.addr != "" && ended(s.done) {
			s.drop() // the pod went away between messages: reopen before writing
		}
		if s.addr == "" {
			ft := s.b.ForwardTimeout
			if ft <= 0 {
				ft = forwardTimeout
			}
			fctx, cancel := context.WithTimeout(ctx, ft)
			f, err := s.b.Forwarder.Open(fctx)
			timedOut := fctx.Err() != nil
			cancel()
			if err != nil {
				last = err
				if timedOut && ctx.Err() == nil {
					last = fmt.Errorf("the port-forward did not open within %s: %w", ft, err)
				}
				if timedOut {
					break
				}
				continue
			}
			s.addr, s.stop, s.done = f.Addr, f.Stop, f.Done
		}
		var wrote atomic.Bool
		tctx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			WroteRequest: func(i httptrace.WroteRequestInfo) {
				if i.Err == nil {
					wrote.Store(true)
				}
			},
		})
		req, err := http.NewRequestWithContext(tctx, http.MethodPost, "http://"+s.addr+"/mcp", bytes.NewReader(line))
		if err != nil {
			return nil, &rpcError{codeInternal, errText(err)}
		}
		req.Host = s.addr // the console's guard wants a loopback Host
		req.Header.Set("Authorization", "Bearer "+s.token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if s.version != "" {
			req.Header.Set("Mcp-Protocol-Version", s.version)
		}
		resp, err := s.hc.Do(req)
		if err == nil {
			return resp, nil
		}
		last = err
		s.drop()
		if wrote.Load() && !resend {
			return nil, mayHaveReceived(err)
		}
		if ctx.Err() != nil || isTimeout(err) {
			break
		}
	}
	return nil, unreachable(last)
}

// drop closes the current forward and the client's idle connections to
// it.
func (s *session) drop() {
	s.stop()
	s.addr, s.stop, s.done = "", func() {}, nil
	s.hc.CloseIdleConnections()
}

// ended reports whether done is closed; a nil done never ends.
func ended(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// exactMethod returns the string under the exact key "method" of a JSON
// object message (Go's struct decoding would also match "Method" or
// "METHOD", which the console may read differently). A batch (an array)
// or anything else has none.
func exactMethod(line []byte) (string, bool) {
	if len(line) == 0 || line[0] != '{' {
		return "", false
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(line, &obj) != nil {
		return "", false
	}
	for k := range obj {
		if k != "method" && strings.EqualFold(k, "method") {
			return "", false // a case variant beside it: unclear which is read
		}
	}
	raw, ok := obj["method"]
	if !ok {
		return "", false
	}
	var method string
	if json.Unmarshal(raw, &method) != nil {
		return "", false
	}
	return method, true
}

// sniffMax is how much of a message sniffID reads.
const sniffMax = 4 << 10

// sniffID returns the top-level "id" (a string or a number) found in the
// first sniffMax bytes of an oversized or invalid message, or nil.
// truncated says msg is already the cut start of a longer message; a
// number that ends exactly at a cut may be the start of a longer one, so
// it gives nil.
func sniffID(msg []byte, truncated bool) json.RawMessage {
	if len(msg) > sniffMax {
		msg, truncated = msg[:sniffMax], true
	}
	dec := json.NewDecoder(bytes.NewReader(msg))
	dec.UseNumber()
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil
	}
	depth := 1
	key := true // the next token at depth 1 is a key
	for {
		t, err := dec.Token()
		if err != nil {
			return nil
		}
		switch v := t.(type) {
		case json.Delim:
			switch v {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return nil
				}
				if depth == 1 {
					key = true
				}
			}
			continue
		}
		if depth != 1 {
			continue
		}
		if !key {
			key = true
			continue
		}
		if t != "id" {
			key = false
			continue
		}
		v, err := dec.Token()
		if err != nil {
			return nil
		}
		switch v := v.(type) {
		case string:
			b, _ := json.Marshal(v)
			return b
		case json.Number:
			if truncated && dec.InputOffset() == int64(len(msg)) {
				return nil // the cut may have split it
			}
			return json.RawMessage(v.String())
		}
		return nil
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout())
}

func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxMessage))
	resp.Body.Close()
}

var errTooLarge = errors.New("a message over 8 MiB")

// readLine reads one newline-terminated line. A line over maxMessage
// bytes (without its newline) is read to its end and dropped, with
// errTooLarge and its first sniffMax bytes.
func readLine(rd *bufio.Reader) ([]byte, error) {
	var buf []byte
	tooLarge := false
	for {
		part, err := rd.ReadSlice('\n')
		if !tooLarge {
			buf = append(buf, part...)
			if len(bytes.TrimRight(buf, "\r\n")) > maxMessage {
				tooLarge, buf = true, bytes.Clone(buf[:sniffMax])
			}
		}
		switch {
		case err == nil:
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF) && (len(buf) > 0 || tooLarge):
		default:
			return nil, err
		}
		if tooLarge {
			return buf, errTooLarge
		}
		return buf, nil
	}
}

// cutError is a failure reading an answer that had started.
type cutError struct{ err error }

func (e *cutError) Error() string { return e.err.Error() }

// responseMessages returns the JSON-RPC messages in the console's answer:
// a JSON body or an event stream; 202 and 204 carry none.
func responseMessages(resp *http.Response) ([][]byte, error) {
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMessage+1))
	if err != nil {
		return nil, &cutError{fmt.Errorf("the connection dropped during the answer: %w", err)}
	}
	if len(body) > maxMessage {
		return nil, errors.New("runnel console sent an answer over 8 MiB")
	}
	if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("runnel console: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		var msgs [][]byte
		for _, ev := range strings.Split(strings.ReplaceAll(string(body), "\r\n", "\n"), "\n\n") {
			var data []string
			for _, l := range strings.Split(ev, "\n") {
				if v, ok := strings.CutPrefix(l, "data:"); ok {
					data = append(data, strings.TrimPrefix(v, " "))
				}
			}
			if len(data) > 0 {
				msgs = append(msgs, []byte(strings.Join(data, "\n")))
			}
		}
		return msgs, nil
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, nil
	}
	return [][]byte{body}, nil
}

// errText is err's message on one line, at most 1 KiB, without control
// characters.
func errText(err error) string {
	if err == nil {
		return "unknown error"
	}
	s := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, err.Error())
	if len(s) > 1024 {
		s = s[:1024] + "…"
	}
	return s
}

func writeError(out io.Writer, id json.RawMessage, e *rpcError) error {
	if id == nil {
		id = json.RawMessage("null")
	}
	b, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": e.code, "message": e.msg}})
	if err != nil {
		return err
	}
	_, err = out.Write(append(b, '\n'))
	return err
}

// newForwarder opens the port-forward to the console; tests replace it.
var newForwarder = func(cfg *rest.Config, local bool) consolecli.Opener {
	return &consolecli.KubeForwarder{Config: cfg, Local: local}
}

// Exit codes of `runnel mcp`.
const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

const usage = `runnel mcp serves Runnel's MCP tools on stdin/stdout, for a coding agent.

Usage:
  runnel mcp [--kubeconfig FILE] [--context NAME]
  runnel mcp --local

The agent launches it; for Claude Code:

  claude mcp add runnel -- runnel mcp --context NAME

or, for the local cluster of runnel up, runnel mcp --local.

It reads the console's token from the Secret runnel-system/runnel-console
with your kubeconfig, port-forwards to the console's pod and relays each
JSON-RPC message to the console's /mcp. It never prompts: stdin and stdout
are the protocol. The context it uses is printed to stderr.

Flags:
`

// Main runs `runnel mcp` with args (those after "mcp") and returns its
// exit code. It serves until stdin ends.
func Main(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("runnel mcp", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var cluster local.ClusterFlags
	cluster.Register(fs)
	usageErr := func(msg string) int {
		fmt.Fprintf(stderr, "runnel mcp: %s\nRun 'runnel mcp --help' for usage.\n", msg)
		return exitUsage
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			fs.SetOutput(stdout)
			fs.PrintDefaults()
			return exitOK
		}
		return usageErr(err.Error())
	}
	if err := cluster.Check(); err != nil {
		return usageErr(err.Error())
	}
	if fs.NArg() > 0 {
		return usageErr(fmt.Sprintf("unexpected argument %q", fs.Arg(0)))
	}
	if err := run(context.Background(), &cluster, stdin, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "runnel mcp: %v\n", err)
		return exitFailed
	}
	return exitOK
}

func run(ctx context.Context, cluster *local.ClusterFlags, stdin io.Reader, stdout, stderr io.Writer) error {
	consolecli.QuietClientGo()
	target, err := cluster.Target()
	if err != nil {
		return err
	}
	fmt.Fprintf(stderr, "runnel mcp: context %s (cluster %s)\n", target.Name, target.Server)
	cfg, err := target.RESTConfig()
	if err != nil {
		return err
	}
	cfg.WarningHandler = rest.NoWarnings{}
	b := &Bridge{
		Forwarder: newForwarder(cfg, target.Local),
		Token: func(ctx context.Context) (string, error) {
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			return consolecli.ReadToken(ctx, cfg, target.Local)
		},
	}
	return b.Serve(ctx, stdin, stdout)
}
