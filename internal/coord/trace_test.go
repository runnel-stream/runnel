package coord

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/telemetry"
	"runnel.stream/runnel/internal/tracing"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/test/progs/otlpsink/sink"
)

// traceUID is the UID of the traced test run: a UUID, as a Run's UID is.
const traceUID = "6f1d2b9e-3c4a-4e8f-9a7b-1d2c3e4f5a6b"

// uuidAuth is testAuth for the run traceUID.
type uuidAuth struct{}

func (uuidAuth) Authenticate(ctx context.Context, tok string) (Identity, error) {
	id, err := testAuth{}.Authenticate(ctx, tok)
	id.RunUID = traceUID
	return id, err
}

// tracedEnv is a testEnv of the run traceUID whose server exports its
// spans through a provider of telemetry.Setup with getenv; the sink is the
// OTLP endpoint getenv may name.
func tracedEnv(t *testing.T, nodes []NodeSpec, getenv func(url string) func(string) string,
	tune ...func(*Config)) (*testEnv, *telemetry.Providers, *sink.Sink) {
	t.Helper()
	s := sink.New()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	p, err := telemetry.Setup(context.Background(), telemetry.Options{Service: names.CoordinatorService, TraceRatio: 1,
		Getenv: getenv(srv.URL)})
	require.NoError(t, err)
	e := newTestEnv(t, nodes, append(tune, func(c *Config) {
		c.Auth = uuidAuth{}
		c.Topology = staticTopology{RunTopology{Namespace: testNS, RunUID: traceUID, Run: "r1", Pipeline: "pl", Nodes: nodes}}
		c.Tracer = p.Tracer
	})...)
	return e, p, s
}

// endpoint names url as the OTLP endpoint.
func endpoint(url string) func(string) string {
	return func(k string) string {
		if k == telemetry.EnvOTLPEndpoint {
			return url
		}
		return ""
	}
}

// noSessions waits until the server has no session left, then flushes
// and stops the providers.
func (e *testEnv) noSessions(p *telemetry.Providers) {
	e.t.Helper()
	e.eventually(func() bool {
		e.srv.mu.Lock()
		defer e.srv.mu.Unlock()
		return len(e.srv.sessions) == 0
	}, "sessions ended")
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(e.t, p.Shutdown(ctx))
}

// streamThrough has src write data, sealed, and sink read it to its EOS;
// both then close.
func streamThrough(t *testing.T, e *testEnv, data []byte) {
	t.Helper()
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, data)
	src.close()

	snk := dial(t, e.addr)
	snk.hello(token("sink", 1), false)
	snk.grant(1 << 20)
	require.Equal(t, uint64(len(data)), snk.waitInputEOS())
	require.Equal(t, data, snk.input)
	snk.close()
}

func TestSessionSpan(t *testing.T) {
	e, p, s := tracedEnv(t, pipeline(stream.ModeReplay), endpoint)
	data := payload(5000, 1)
	begin := time.Now()
	streamThrough(t, e, data)
	e.noSessions(p)

	tid, ok := tracing.RunTraceID(traceUID)
	require.True(t, ok)
	byNode := map[string]sink.Span{}
	for _, sp := range s.Spans() {
		require.Equal(t, names.SpanSession, sp.Name)
		require.Equal(t, tid.String(), sp.TraceID, "the run's UID")
		require.Equal(t, names.CoordinatorService, sp.Service)
		byNode[sp.Attributes[names.TraceAttrNode].(string)] = sp
	}
	require.Len(t, byNode, 2, "a span per session")
	for node, sp := range byNode {
		require.Equal(t, tracing.AttemptSpanID(traceUID, node, -1, 1).String(), sp.ParentID, "under the attempt's span")
		require.Equal(t, testNS, sp.Attributes[names.TraceAttrNamespace])
		require.Equal(t, "pl", sp.Attributes[names.TraceAttrPipeline])
		require.Equal(t, "r1", sp.Attributes[names.TraceAttrRun])
		require.Equal(t, int64(-1), sp.Attributes[names.TraceAttrSlot])
		require.Equal(t, int64(1), sp.Attributes[names.TraceAttrAttempt])
		require.Equal(t, endClosed, sp.Attributes[names.TraceAttrReason])
		require.False(t, sp.Failed)
		require.False(t, sp.Start.Before(begin.Truncate(time.Microsecond)), "%s: start %s", node, sp.Start)
		require.False(t, sp.End.Before(sp.Start))
		require.NotEqual(t, sp.ParentID, sp.SpanID)
	}
	require.Equal(t, int64(len(data)), byNode["src"].Attributes[names.TraceAttrBytesReceived])
	require.Equal(t, int64(0), byNode["src"].Attributes[names.TraceAttrBytesDelivered])
	require.Equal(t, int64(0), byNode["sink"].Attributes[names.TraceAttrBytesReceived])
	require.Equal(t, int64(len(data)), byNode["sink"].Attributes[names.TraceAttrBytesDelivered])
}

// A refused HELLO starts no span; a session the coordinator closes with an
// ERROR ends failed, with the ERROR as its reason.
func TestSessionSpanRefusedAndFailed(t *testing.T) {
	e, p, s := tracedEnv(t, pipeline(stream.ModeReplay), endpoint)
	bad := dial(t, e.addr)
	bad.send(&wire.Hello{Token: token("nosuch", 1)})
	bad.expectError(wire.KindAuth)
	bad.close()

	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(9, 0, []byte("x")) // no such port
	src.expectError(wire.KindProtocol)
	src.close()
	e.noSessions(p)

	spans := s.Spans()
	require.Len(t, spans, 1)
	require.True(t, spans[0].Failed)
	require.Contains(t, spans[0].Attributes[names.TraceAttrReason], wire.KindProtocol+": ")
}

// TestSessionSpanError: a failed session's span carries error.type
// "error" and its end reason as error.message; one that ended well has
// neither.
func TestSessionSpanError(t *testing.T) {
	e, p, s := tracedEnv(t, pipeline(stream.ModeReplay), endpoint)
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(9, 0, []byte("x")) // no such port
	src.expectError(wire.KindProtocol)
	src.close()
	snk := dial(t, e.addr)
	snk.hello(token("sink", 1), false)
	snk.close()
	e.noSessions(p)

	byNode := map[string]sink.Span{}
	for _, sp := range s.Spans() {
		byNode[sp.Attributes[names.TraceAttrNode].(string)] = sp
	}
	require.Len(t, byNode, 2)
	failed := byNode["src"]
	require.True(t, failed.Failed)
	require.Equal(t, "error", failed.Attributes[names.TraceAttrErrorType])
	require.Equal(t, failed.Attributes[names.TraceAttrReason], failed.Attributes[names.TraceAttrErrorMessage])
	require.Contains(t, failed.Attributes[names.TraceAttrErrorMessage], wire.KindProtocol+": ")
	ok := byNode["sink"]
	require.False(t, ok.Failed)
	require.NotContains(t, ok.Attributes, names.TraceAttrErrorType)
	require.NotContains(t, ok.Attributes, names.TraceAttrErrorMessage)
}

// A coordinator given no tracer builds no span: here the telemetry's,
// set up with neither an OTLP endpoint nor a history target, is a no-op
// one, and no span leaves the process even with an endpoint in the
// process environment. (The coordinator binary always gives one, as its
// telemetry always has the history target.)
func TestNoSpansWithoutEndpoint(t *testing.T) {
	var url string
	e, p, s := tracedEnv(t, pipeline(stream.ModeReplay), func(u string) func(string) string {
		url = u
		return func(string) string { return "" }
	})
	t.Setenv(telemetry.EnvOTLPEndpoint, url)
	streamThrough(t, e, payload(3000, 2))
	e.noSessions(p)
	require.Empty(t, s.Spans())
}

// A replica session of a parallel node is under its slot's attempt span;
// a session of any other node under slot -1, whatever its identity says.
func TestSessionSpanParent(t *testing.T) {
	rt := &runTrace{id: [16]byte{1}}
	r := &runState{trace: rt}
	id := Identity{Namespace: testNS, RunUID: traceUID, Node: "n", Attempt: 3, Slot: 2}
	require.Equal(t, tracing.AttemptSpanID(traceUID, "n", 2, 3), newSessionTrace(r, &nodeState{par: &parallelNode{}}, id).span.Parent)
	require.Equal(t, tracing.AttemptSpanID(traceUID, "n", -1, 3), newSessionTrace(r, &nodeState{}, id).span.Parent)
	require.Nil(t, newSessionTrace(&runState{}, &nodeState{}, id), "an untraced run")
}

// TestSessionSpanBatchEvents: a replica's failed batch and the lease it
// leaves behind when it disconnects, which then lapses, are events on its
// session's span, which is exported once the lease has lapsed.
func TestSessionSpanBatchEvents(t *testing.T) {
	clk := newFakeClock()
	e, p, s := tracedEnv(t, parNodes(2, 100), endpoint, withClock(clk), func(c *Config) {
		c.Sleep = func(time.Duration) { time.Sleep(time.Millisecond) }
		c.BatchAge = time.Hour
		c.BatchLeaseGrace = 30 * time.Second
	})
	parallel := func() *ParallelStatus {
		st, ok := e.srv.NodeStatus(testNS, traceUID, parNode)
		require.True(t, ok)
		return st.Parallel
	}
	src := source(t, e, payload(300, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.failWith(b, 3, "boom")
	r0.take()
	r0.close()
	e.eventually(func() bool { return len(parallel().Connected) == 0 }, "slot 0 gone")
	require.Equal(t, int64(1), parallel().Running, "its lease is in its grace")
	clk.Advance(30 * time.Second)
	e.eventually(func() bool { return parallel().Running == 0 }, "the lease lapsed")
	src.close()
	e.noSessions(p)

	var rep []sink.Span
	for _, sp := range s.Spans() {
		if sp.Attributes[names.TraceAttrNode] == parNode {
			rep = append(rep, sp)
		}
	}
	require.Len(t, rep, 1)
	sp := rep[0]
	require.Equal(t, tracing.AttemptSpanID(traceUID, parNode, 0, 1).String(), sp.ParentID, "under slot 0's attempt")
	require.Equal(t, int64(0), sp.Attributes[names.TraceAttrSlot])
	require.Len(t, sp.Events, 2)
	require.Equal(t, names.EventBatchFailed, sp.Events[0].Name)
	require.Equal(t, int64(3), sp.Events[0].Attributes[names.TraceAttrExitCode])
	require.Equal(t, "boom", sp.Events[0].Attributes[names.TraceAttrMessage])
	require.Equal(t, int64(b.Start), sp.Events[0].Attributes[names.TraceAttrBatch])
	require.Equal(t, names.EventLeaseLapsed, sp.Events[1].Name)
	require.True(t, sp.Events[1].Time.After(sp.End), "the lease lapsed after the connection ended")
}

// TestSessionSpanEventsBounded: a session span keeps the first and the
// newest events up to maxSpanEvents, holds no more however many come, and
// exports how many it dropped.
func TestSessionSpanEventsBounded(t *testing.T) {
	_, p, s := tracedEnv(t, pipeline(stream.ModeReplay), endpoint)
	tid, ok := tracing.RunTraceID(traceUID)
	require.True(t, ok)
	st := &sessionTrace{tr: p.Tracer, span: tracing.Span{Trace: tid, ID: tracing.SpanID("s"), Name: names.SpanSession}}
	base := time.Unix(1_000_000, 0)
	st.accept(base)
	const total = 1000
	at := func(i int) time.Time { return base.Add(time.Duration(i) * time.Millisecond) }
	for i := range maxSpanEvents + 10 {
		st.event(names.EventBatchFailed, at(i))
	}
	held := cap(st.first) + len(st.newest)
	for i := maxSpanEvents + 10; i < total; i++ {
		st.event(names.EventBatchFailed, at(i))
	}
	require.Equal(t, held, cap(st.first)+len(st.newest), "memory does not grow with more events")
	st.end(at(total), endClosed, false)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(t, p.Shutdown(ctx))

	spans := s.Spans()
	require.Len(t, spans, 1)
	sp := spans[0]
	require.Len(t, sp.Events, maxSpanEvents)
	require.Equal(t, int64(total-maxSpanEvents), sp.Attributes[names.TraceAttrEventsDropped])
	half := maxSpanEvents / 2
	for i := range half {
		require.True(t, at(i).Equal(sp.Events[i].Time), "event %d is the %dth", i, i)
		require.True(t, at(total-half+i).Equal(sp.Events[half+i].Time), "event %d is the %dth", half+i, total-half+i)
	}
}
