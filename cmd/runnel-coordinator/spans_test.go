package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// TestSessionSpanKeptInHistory: a coordinator without
// OTEL_EXPORTER_OTLP_ENDPOINT keeps the span of a session in the run
// history, and it is in the store by the time run returns. The writer's
// timer (5 s) does not fire in the test's time, so the chunk is written
// by the shutdown path (keepSpans). The in-memory store has no Close, so
// this does not check the order against the store's Close.
func TestSessionSpanKeptInHistory(t *testing.T) {
	const ns, uid = "team-a", "6f1d2b9e-3c4a-4e8f-9a7b-1d2c3e4f5a6b"
	dir := t.TempDir()
	auth := filepath.Join(dir, "auth.json")
	require.NoError(t, os.WriteFile(auth,
		[]byte(`{"tok":{"namespace":"`+ns+`","runUID":"`+uid+`","node":"src","attempt":1}}`), 0o600))
	topo := filepath.Join(dir, "topology")
	require.NoError(t, os.MkdirAll(filepath.Join(topo, ns), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(topo, ns, uid+".json"),
		[]byte(`{"namespace":"`+ns+`","runUID":"`+uid+`","run":"r1","pipeline":"pl","nodes":[{"id":"src","outputs":["output"]}]}`), 0o600))

	store := objstore.NewMem()
	args := []string{"--listen", "127.0.0.1:0", "--metrics-listen", "", "--s3-bucket", "b", "--plaintext",
		"--auth-file", auth, "--topology-dir", topo}
	var stderr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- run(ctx, args, noEnv, &stderr, storeOf(store)) }()
	listening := regexp.MustCompile(`listening on (\S+)`)
	require.Eventually(t, func() bool { return listening.MatchString(stderr.String()) },
		10*time.Second, 5*time.Millisecond)

	conn, err := net.Dial("tcp", listening.FindStringSubmatch(stderr.String())[1])
	require.NoError(t, err)
	f, err := wire.Encode(&wire.Hello{Token: "tok"})
	require.NoError(t, err)
	require.NoError(t, wire.WriteFrame(conn, f))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
	f, err = wire.ReadFrame(conn)
	require.NoError(t, err)
	m, err := wire.Decode(f)
	require.NoError(t, err)
	require.IsType(t, &wire.HelloAck{}, m, stderr.String())
	require.NoError(t, conn.Close())

	cancel()
	select {
	case code := <-done:
		require.Equal(t, exitOK, code, stderr.String())
	case <-time.After(15 * time.Second):
		t.Fatal("coordinator did not shut down")
	}

	runDir := history.SpanRunDir(names.Product, ns, uid)
	require.Contains(t, runDir, "history/spans/"+ns+"/"+uid+"/")
	objs, err := store.List(context.Background(), runDir)
	require.NoError(t, err)
	require.NotEmpty(t, objs, "no span chunk under %s\n%s", runDir, stderr.String())
	for _, o := range objs {
		require.True(t, strings.HasSuffix(o.Key, ".ndjson"), o.Key)
	}
	spans, _, err := history.ReadSpans(context.Background(), store, names.Product, ns, uid, 0)
	require.NoError(t, err)
	var session *history.Span
	for i := range spans {
		if spans[i].Name == names.SpanSession {
			session = &spans[i]
		}
	}
	require.NotNil(t, session, "spans: %+v", spans)
	require.Equal(t, history.SpanFromCoordinator, session.From)
	require.Equal(t, ns, session.Attrs["namespace"])
	require.Equal(t, "src", session.Attrs["node"])
	require.Equal(t, strings.ReplaceAll(uid, "-", ""), session.TraceID)
}

// TestShutdownBudget: with a FlushSpans and a span writer Close that both
// stall (ignoring their context), the telemetry shutdown starts no later
// than the spans' share of the budget after the start, and the whole
// shutdown ends within the budget's total.
func TestShutdownBudget(t *testing.T) {
	b := shutdownBudget{flush: 150 * time.Millisecond, spans: 300 * time.Millisecond,
		total: 500 * time.Millisecond}
	const slack = 100 * time.Millisecond
	stall := make(chan struct{})
	defer close(stall)
	flushDeadline, closeDeadline := make(chan time.Time, 1), make(chan time.Time, 1)
	start := time.Now()
	keepSpansWithin(b, start,
		func(ctx context.Context) error { d, _ := ctx.Deadline(); flushDeadline <- d; <-stall; return nil },
		func() {}, make(chan struct{}), // a Run that never ends
		func(ctx context.Context) error { d, _ := ctx.Deadline(); closeDeadline <- d; <-stall; return nil },
		func(string, ...any) {})
	telemetryAt := time.Since(start)
	require.LessOrEqual(t, telemetryAt, b.spans+slack, "telemetry step starts by the spans' share")
	require.Equal(t, start.Add(b.flush), <-flushDeadline)
	require.Equal(t, start.Add(b.spans), <-closeDeadline)

	ctx, cancel := b.telemetryContext(start)
	defer cancel()
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	require.Equal(t, start.Add(b.total), deadline)
	<-ctx.Done() // a telemetry shutdown that stalls to its deadline
	require.LessOrEqual(t, time.Since(start), b.total+slack, "the whole shutdown")

	// The coordinator's budget: 1.5 s, 3 s, 5 s, leaving the telemetry 2 s.
	require.Equal(t, shutdownBudget{flush: 1500 * time.Millisecond, spans: 3 * time.Second,
		total: telemetryShutdownTimeout}, telemetryBudget)
	require.Equal(t, 5*time.Second, telemetryShutdownTimeout)
	require.GreaterOrEqual(t, telemetryBudget.total-telemetryBudget.spans, 2*time.Second)
}

// TestListenerFailureExits: a listener that cannot be opened, the main
// one or the api's, ends run with exitError, past the loops and the span
// writer's last write, without hanging.
func TestListenerFailureExits(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = taken.Close() })
	addr := taken.Addr().String()
	for name, args := range map[string][]string{
		"main": {"--listen", addr},
		"api":  {"--listen", "127.0.0.1:0", "--api-listen", addr, "--api-token-file", writeToken(t)},
	} {
		args = append(args, "--metrics-listen", "", "--s3-bucket", "b", "--plaintext",
			"--auth-file", writeTestFile(t, "auth.json", "{}"), "--topology-dir", t.TempDir())
		var stderr syncBuffer
		done := make(chan int, 1)
		go func() { done <- run(context.Background(), args, noEnv, &stderr, storeOf(objstore.NewMem())) }()
		select {
		case code := <-done:
			require.Equal(t, exitError, code, "%s: %s", name, stderr.String())
			require.Contains(t, stderr.String(), "address already in use", name)
		case <-time.After(15 * time.Second):
			t.Fatalf("%s: run did not return", name)
		}
	}
}

func writeToken(t *testing.T) string {
	return writeTestFile(t, "token", "tok\n")
}

func writeTestFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
	return p
}
