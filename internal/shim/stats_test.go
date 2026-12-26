package shim

import (
	"bytes"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// frameProxy forwards connections to target frame by frame and records
// every frame the shim sends. With noFeatures set, the coordinator's
// HELLO_ACK reaches the shim without its feature list, as from a
// coordinator that predates them. With history set, the HELLO_ACK
// lists names.FeatureHistory (as the coordinator's does), and the LOG
// and SAMPLE frames are recorded but not forwarded, so that the tests
// see what the shim sent and nothing is written. With noHistory set, the
// HELLO_ACK reaches the shim without names.FeatureHistory, as from a
// coordinator that predates it. While paused, the frames after the HELLO are not read from the shim.
type frameProxy struct {
	l          net.Listener
	target     string
	noFeatures bool
	history    bool
	noHistory  bool
	paused     atomic.Bool

	mu     sync.Mutex
	frames []wire.Frame
}

func newFrameProxy(t *testing.T, target string, noFeatures bool) *frameProxy {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &frameProxy{l: l, target: target, noFeatures: noFeatures}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go p.forward(c)
		}
	}()
	return p
}

func (p *frameProxy) addr() string { return p.l.Addr().String() }

func (p *frameProxy) forward(c net.Conn) {
	defer c.Close()
	s, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer s.Close()
	go func() {
		defer c.Close()
		for first := true; ; first = false {
			f, err := wire.ReadFrame(s)
			if err != nil {
				return
			}
			if first && (p.noFeatures || p.history || p.noHistory) && f.Type == wire.THelloAck {
				m, err := wire.Decode(f)
				if err != nil {
					return
				}
				ack := m.(*wire.HelloAck)
				if p.noFeatures {
					ack.Features = nil
				}
				ack.Features = slices.DeleteFunc(ack.Features, func(f string) bool { return f == names.FeatureHistory })
				if p.history {
					ack.Features = append(ack.Features, names.FeatureHistory)
				}
				if f, err = wire.Encode(ack); err != nil {
					return
				}
			}
			if wire.WriteFrame(c, f) != nil {
				return
			}
		}
	}()
	for first := true; ; first = false {
		for !first && p.paused.Load() {
			time.Sleep(5 * time.Millisecond)
		}
		f, err := wire.ReadFrame(c)
		if err != nil {
			if cw, ok := s.(*net.TCPConn); ok {
				_ = cw.CloseWrite()
			}
			_, _ = s.Read(make([]byte, 1)) // wait for the coordinator's close
			return
		}
		p.mu.Lock()
		p.frames = append(p.frames, f)
		p.mu.Unlock()
		if p.history && (f.Type == wire.TLog || f.Type == wire.TSample) {
			continue
		}
		if wire.WriteFrame(s, f) != nil {
			return
		}
	}
}

// sent returns the frames the shim has sent so far.
func (p *frameProxy) sent() []wire.Frame {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]wire.Frame(nil), p.frames...)
}

// stats returns the STATS frames the shim has sent so far.
func (p *frameProxy) stats(t *testing.T) []*wire.Stats {
	t.Helper()
	var out []*wire.Stats
	for _, f := range p.sent() {
		if f.Type != wire.TStats {
			continue
		}
		require.LessOrEqual(t, len(f.Payload), 64<<10, "STATS frame size")
		m, err := wire.Decode(f)
		require.NoError(t, err)
		out = append(out, m.(*wire.Stats))
	}
	return out
}

// fakeClock is an Options.now that moves only when told.
type fakeClock struct{ ns atomic.Int64 }

func newFakeClock() *fakeClock {
	c := &fakeClock{}
	c.ns.Store(time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *fakeClock) now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) advance(d time.Duration) { c.ns.Add(int64(d)) }

// metricLine is a metric control message.
func metricLine(name, kind string, value any) string {
	return control(KindMetric, fmt.Sprintf(`,"name":%q,"kind":%q,"value":%v`, name, kind, value))
}

// threeCounters prints 300 metric lines of the counters a, b and c (value
// i for line i) on stderr and "out" on stdout.
const threeCounters = `i=0; while [ $i -lt 300 ]; do case $((i % 3)) in 0) n=a;; 1) n=b;; 2) n=c;; esac; ` +
	`printf '{"runnel":"metric","name":"%s","kind":"counter","value":%d,"unit":"rows"}\n' $n $i >&2; i=$((i + 1)); done; echo out`

func metricsOf(st *wire.Stats) map[string]wire.ExtMetric {
	out := map[string]wire.ExtMetric{}
	for _, m := range st.Metrics {
		out[m.Name] = m
	}
	return out
}

// 300 metric lines of three names in 2 s of fake time: one STATS (the one
// before the EOS) with three counters summed; every line still on stderr.
func TestStatsAggregatesCounters(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newFrameProxy(t, e.addr, false)
	clk := newFakeClock()
	r := e.runWith(Options{Token: token("src", 1), Command: sh(threeCounters + `; sleep 0.2`), CoordinatorAddr: p.addr(),
		now: func() time.Time { clk.advance(time.Millisecond); return clk.now() }})
	r.requireExit(0)
	require.Equal(t, "out\n", string(e.content("src", "output")))
	st := p.stats(t)
	require.Len(t, st, 1)
	require.Zero(t, st[0].Replayed)
	require.Len(t, st[0].Metrics, 3)
	got := metricsOf(st[0])
	for name, sum := range map[string]float64{"a": 14850, "b": 14950, "c": 15050} {
		require.Equal(t, wire.ExtMetric{Name: name, Kind: names.ExtCounter, Value: sum}, got[name])
	}
	require.Equal(t, 300, strings.Count(r.stderr.String(), `"runnel":"metric"`), "metric lines on stderr")
}

// TestStatsBeforeEOS: the STATS of an ordinary node precedes its EOSes on
// the wire.
func TestStatsBeforeEOS(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output", "other")})
	p := newFrameProxy(t, e.addr, false)
	script := fmt.Sprintf(`echo '%s' >&2; echo '%s' >&2; echo x`,
		control(KindRoute, `,"port":"other","lines":1`), metricLine("rows", "counter", 2))
	e.runWith(Options{Token: token("src", 1), Command: sh(script), CoordinatorAddr: p.addr()}).requireExit(0)
	var types []wire.Type
	for _, f := range p.sent() {
		if f.Type == wire.TStats || f.Type == wire.TEOS {
			types = append(types, f.Type)
		}
	}
	require.Equal(t, []wire.Type{wire.TStats, wire.TEOS, wire.TEOS}, types)
	require.Equal(t, []wire.ExtMetric{{Name: "rows", Kind: names.ExtCounter, Value: 2}}, p.stats(t)[0].Metrics)
}

// Review focus 5: a coordinator whose HELLO_ACK lists no features never
// gets a STATS; the metric lines are still on stderr.
func TestNoStatsWithoutFeature(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newFrameProxy(t, e.addr, true)
	r := e.runWith(Options{Token: token("src", 1), Command: sh(threeCounters), CoordinatorAddr: p.addr()})
	r.requireExit(0)
	require.Equal(t, "out\n", string(e.content("src", "output")))
	require.NotEmpty(t, p.sent())
	for _, f := range p.sent() {
		require.NotEqual(t, wire.TStats, f.Type)
	}
	require.Equal(t, 300, strings.Count(r.stderr.String(), `"runnel":"metric"`), "metric lines on stderr")
	h, err := wire.Decode(p.sent()[0])
	require.NoError(t, err)
	require.Equal(t, []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack, names.FeatureLost, names.FeatureHistory}, h.(*wire.Hello).Features, "the shim lists its features")
}

// The timer sends what was gathered once 10 s have passed, and not before.
func TestStatsEvery10s(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newFrameProxy(t, e.addr, false)
	clk := newFakeClock()
	marker := filepath.Join(t.TempDir(), "go")
	script := fmt.Sprintf(`echo '%s' >&2; echo first >&2; while [ ! -e %s ]; do sleep 0.01; done; echo '%s' >&2; echo '%s' >&2`,
		metricLine("depth", "gauge", 5), marker, metricLine("depth", "gauge", 7), metricLine("depth", "gauge", -3))
	r := e.runWith(Options{Token: token("src", 1), Command: sh(script), CoordinatorAddr: p.addr(), now: clk.now})
	e.eventually(func() bool { return strings.Contains(r.stderr.String(), "first") }, "first line")
	clk.advance(9 * time.Second)
	time.Sleep(3 * ackInterval)
	require.Empty(t, p.stats(t), "STATS before 10 s")
	clk.advance(time.Second)
	e.eventually(func() bool { return len(p.stats(t)) == 1 }, "STATS after 10 s")
	require.Equal(t, []wire.ExtMetric{{Name: "depth", Kind: names.ExtGauge, Value: 5}}, p.stats(t)[0].Metrics)
	require.NoError(t, os.WriteFile(marker, nil, 0o600))
	r.requireExit(0)
	st := p.stats(t)
	require.Len(t, st, 2)
	require.Equal(t, []wire.ExtMetric{{Name: "depth", Kind: names.ExtGauge, Value: -3}}, st[1].Metrics, "a gauge's last value")
}

// TestReplayedBytesReported: the second attempt of a replay node reports
// the bytes it regenerated and discarded.
func TestReplayedBytesReported(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond))
	const total = 3 << 20
	cmd := append([]string{genBin}, genArgs(total, 9)...)
	e.killAt(e.run("src", 1, cmd...), "src", 1<<20, total)
	e.eventually(func() bool { return !e.status("src").Connected }, "attempt 1 ended")
	released := e.status("src").Ports[0].Released
	require.Positive(t, released)

	p := newFrameProxy(t, e.addr, false)
	e.runWith(Options{Token: token("src", 2), Command: cmd, CoordinatorAddr: p.addr()}).requireExit(0)
	var replayed uint64
	for _, st := range p.stats(t) {
		replayed += st.Replayed
	}
	require.Equal(t, released, replayed)
	requireSame(t, genOutput(t, genArgs(total, 9)...), e.content("src", "output"), "stream")
}

// Review focus 2: hostile and silly metric lines. Nothing panics, the
// aggregate stays bounded, what is not kept is counted, and a metric line
// per record costs little.
func TestHostileMetricLines(t *testing.T) {
	const records = 50_000
	hostile := []string{
		metricLine(strings.Repeat("X", 10<<10), "counter", 1),           // kept, cut to 64 bytes
		control(KindMetric, `,"name":"nan","kind":"gauge","value":NaN`), // not JSON: a plain line
		control(KindMetric, `,"name":"inf","kind":"gauge","value":+Inf`),
		metricLine("str", "gauge", `"NaN"`),                // dropped
		metricLine("big", "gauge", "1e999"),                // dropped
		metricLine("neg", "counter", -1),                   // dropped
		metricLine("hist", "histogram", 1),                 // dropped
		control(KindMetric, `,"kind":"counter","value":1`), // no name: dropped
		metricLine("ovf", "counter", "1e308"),              // kept
		metricLine("ovf", "counter", "1e308"),              // the sum would be +Inf: dropped, 1e308 kept
	}
	script := ""
	for _, l := range hostile {
		script += fmt.Sprintf("echo '%s' >&2; ", l)
	}
	script += `awk 'BEGIN { for (i = 0; i < 10000; i++) printf "{\"runnel\":\"metric\",\"name\":\"n%d\",\"kind\":\"gauge\",\"value\":%d}\n", i, i > "/dev/stderr" }'; ` +
		`echo hostile-done >&2; while [ ! -e "$MARKER" ]; do sleep 0.01; done; exec ` + ctlBin + ` metric=rows`
	const keptHostile, droppedHostile = 2, 6

	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("m", replay, "src", "output")})
	args := genArgs(records*64, 21, "-line", "64")
	e.run("src", 1, append([]string{genBin}, args...)...).requireExit(0)
	p := newFrameProxy(t, e.addr, false)
	clk := newFakeClock()
	marker := filepath.Join(t.TempDir(), "go")
	t.Setenv("MARKER", marker)
	r := e.runWith(Options{Token: token("m", 1), Command: sh(script), CoordinatorAddr: p.addr(), now: clk.now})
	e.eventually(func() bool { return strings.Contains(r.stderr.String(), "hostile-done") }, "hostile lines read")
	clk.advance(statsInterval)
	e.eventually(func() bool { return len(p.stats(t)) == 1 }, "STATS of the hostile lines")
	require.NoError(t, os.WriteFile(marker, nil, 0o600))
	r.requireExit(0)
	requireSame(t, genOutput(t, args...), e.content("m", "output"), "stream")

	st := p.stats(t)
	require.Len(t, st, 2)
	first := metricsOf(st[0])
	require.Len(t, st[0].Metrics, maxStatsNames+1, "bounded, plus dropped")
	require.Equal(t, float64(1), first[strings.Repeat("x", names.MaxExtNameBytes)].Value)
	require.Equal(t, 1e308, first["ovf"].Value, "a sum that would overflow is not stored")
	require.Equal(t, float64(droppedHostile+10_000-(maxStatsNames-keptHostile)), first[names.ExtDroppedName].Value)
	require.Equal(t, []wire.ExtMetric{{Name: "rows", Kind: names.ExtCounter, Value: records}}, st[1].Metrics)
	require.Contains(t, r.stderr.String(), `"value":NaN`, "a line that is not JSON is passed on")

	// Throughput: the node with a metric line per record, against the same
	// with a log line per record of the same length (the stderr path every
	// line takes), and
	// for information without either.
	// The runs are interleaved (plain, log, metric, repeated) and the best
	// of each is compared, so that a change of load cannot bias the ratio.
	once := func(cmd ...string) time.Duration {
		e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("m", replay, "src", "output")})
		e.run("src", 1, append([]string{genBin}, args...)...).requireExit(0)
		start := time.Now()
		e.run("m", 1, cmd...).requireExit(0)
		return time.Since(start)
	}
	cmds := [][]string{{ctlBin}, {ctlBin, "log=rows-rows-rows-rows"}, {ctlBin, "metric=rows"}}
	best := []time.Duration{1<<63 - 1, 1<<63 - 1, 1<<63 - 1}
	for range 5 {
		for i, cmd := range cmds {
			best[i] = min(best[i], once(cmd...))
		}
	}
	plain, logged, metered := best[0], best[1], best[2]
	t.Logf("%d records: %v without stderr lines, %v with a log line per record, %v with a metric line per record",
		records, plain, logged, metered)
	if raceEnabled {
		return
	}
	require.Less(t, float64(metered), 1.2*float64(logged), "throughput with a metric line per record")
}

// A replica sends its STATS when its session ends in order (here at
// FINISH), not per batch: one STATS after the last COMMIT, with every
// batch's metric lines.
func TestStatsReplicaAtFinish(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1000, 0))
	args := genArgs(5000, 3)
	e.feed(append([]string{genBin}, args...)...)
	p := newFrameProxy(t, e.addr, false)
	clk := newFakeClock()
	cmd := sh(fmt.Sprintf(`tr a-z A-Z; echo '%s' >&2`, metricLine("batches", "counter", 1)))
	e.runWith(Options{Token: parTok(0, 1), Command: cmd, CoordinatorAddr: p.addr(), after: fastBackoff, now: clk.now}).requireExit(0)
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.parOutput("output"), "output")
	var types []wire.Type
	for _, f := range p.sent() {
		if f.Type == wire.TStats || f.Type == wire.TCommit {
			types = append(types, f.Type)
		}
	}
	require.Equal(t, []wire.Type{wire.TCommit, wire.TCommit, wire.TCommit, wire.TCommit, wire.TCommit, wire.TStats}, types)
	require.Equal(t, []wire.ExtMetric{{Name: "batches", Kind: names.ExtCounter, Value: 5}}, p.stats(t)[0].Metrics)
}

// A replica told to stop sends its STATS before it closes the session.
func TestStatsReplicaAtStop(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1000, 0))
	e.feed(append([]string{genBin}, genArgs(5000, 3)...)...)
	p := newFrameProxy(t, e.addr, false)
	marker := filepath.Join(t.TempDir(), "started")
	cmd := sh(fmt.Sprintf(`echo '%s' >&2; touch %s; exec sleep 30`, metricLine("batches", "counter", 1), marker))
	b := runBinaryAt(t, p.addr(), []string{names.EnvDrainSeconds + "=0"}, parTok(0, 1), cmd...)
	// The metric line is written before the marker. Whether the shim has
	// read it when the stop lands or not, it reads the process's stderr to
	// its end before the session closes.
	e.eventually(func() bool { _, err := os.Stat(marker); return err == nil }, "batch started")
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, ExitTerminated, b.exitCode(t))
	st := p.stats(t)
	require.Len(t, st, 1)
	require.Equal(t, []wire.ExtMetric{{Name: "batches", Kind: names.ExtCounter, Value: 1}}, st[0].Metrics)
}

// An ordinary node told to stop sends its STATS once its program's output
// is delivered, before the closing ERROR.
func TestStatsAtStop(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newFrameProxy(t, e.addr, false)
	marker := filepath.Join(t.TempDir(), "started")
	cmd := sh(fmt.Sprintf(`echo '%s' >&2; echo x; touch %s; exec sleep 30`, metricLine("rows", "counter", 4), marker))
	b := runBinaryAt(t, p.addr(), nil, token("src", 1), cmd...)
	e.eventually(func() bool { _, err := os.Stat(marker); return err == nil }, "started")
	time.Sleep(3 * ackInterval) // the metric line is read
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, ExitTerminated, b.exitCode(t))
	var types []wire.Type
	for _, f := range p.sent() {
		if f.Type == wire.TStats || f.Type == wire.TError {
			types = append(types, f.Type)
		}
	}
	require.Equal(t, []wire.Type{wire.TStats, wire.TError}, types)
	require.Equal(t, []wire.ExtMetric{{Name: "rows", Kind: names.ExtCounter, Value: 4}}, p.stats(t)[0].Metrics)
	require.Equal(t, "x\n", string(e.content("src", "output")))
}

// TestEncodeFailureIsNotFatal: a frame that cannot be encoded does not
// panic. A STATS is dropped and the connection lives on; any other frame
// closes the connection as a write failure does, so that the shim's
// reconnection takes over.
func TestEncodeFailureIsNotFatal(t *testing.T) {
	newPipe := func() (*conn, net.Conn, *bytes.Buffer) {
		a, b := net.Pipe()
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
		var logged bytes.Buffer
		var mu sync.Mutex
		logf := func(format string, args ...any) {
			mu.Lock()
			defer mu.Unlock()
			fmt.Fprintf(&logged, format+"\n", args...)
		}
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
		return newConn(a, 1, make(chan any, 8), done, logf), b, &logged
	}

	t.Run("stats", func(t *testing.T) {
		c, peer, logged := newPipe()
		require.NotPanics(t, func() {
			c.send(&wire.Stats{Metrics: []wire.ExtMetric{{Name: "x", Kind: names.ExtCounter, Value: math.Inf(1)}}})
		})
		require.Contains(t, logged.String(), "*wire.Stats")
		c.send(&wire.Ping{}) // the connection lives on: the next frame is the PING
		f, err := wire.ReadFrame(peer)
		require.NoError(t, err)
		require.Equal(t, wire.TPing, f.Type)
	})
	t.Run("other", func(t *testing.T) {
		c, peer, logged := newPipe()
		require.NotPanics(t, func() { c.send(&wire.Data{Bytes: make([]byte, wire.MaxPayload)}) })
		require.Contains(t, logged.String(), "wire.Data")
		_, err := wire.ReadFrame(peer)
		require.Error(t, err, "the connection is closed")
	})
}

// TestStatsWrittenWhileStopping: metric lines a process writes while the
// shim waits for it to exit (here on the stop signal, in both modes) are
// kept and reach the final STATS.
func TestStatsWrittenWhileStopping(t *testing.T) {
	for _, process := range []string{names.ProcessBatch, names.ProcessWorker} {
		t.Run(process, func(t *testing.T) {
			addr, conns := fakeCoord(t)
			marker := filepath.Join(t.TempDir(), "started")
			cmd := sh(fmt.Sprintf(`late() { echo '%s' >&2; exit 0; }; trap late TERM; touch %s; sleep 30 & wait`, metricLine("late", "counter", 1), marker))
			b := runBinaryAt(t, addr, []string{names.EnvDrainSeconds + "=0"}, "x#1", cmd...)
			f := nextConn(t, conns)
			await[wire.Hello](f)
			f.write(parAckFailed(process))
			f.leaseOne()
			waitFile(t, marker)
			require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
			var got []wire.ExtMetric
			for _, m := range f.framesToEOF() {
				if st, ok := m.(*wire.Stats); ok {
					got = append(got, st.Metrics...)
				}
			}
			require.Equal(t, ExitTerminated, b.exitWithin(t, waitFor))
			require.Equal(t, []wire.ExtMetric{{Name: "late", Kind: names.ExtCounter, Value: 1}}, got)
		})
	}
}
