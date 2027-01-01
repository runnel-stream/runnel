package coord

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/history/rec"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// begin sends the header of a frame of type t with n bytes, and part of them.
func (c *testClient) begin(t wire.Type, n int, part []byte) {
	_, _ = c.conn.Write(binary.BigEndian.AppendUint32([]byte{byte(t)}, uint32(n)))
	_, _ = c.conn.Write(part)
}

// TestLargeFramesAreRefused: by their header, before anything of them is kept.
func TestLargeFramesAreRefused(t *testing.T) {
	nodes := pipeline(stream.ModeCheckpoint)
	e := newTestEnv(t, nodes)
	attempt := 0
	for typ, want := range map[wire.Type]struct {
		max  int
		kind string
	}{
		wire.TData:       {256<<10 + 9, wire.KindProtocol},
		wire.TCheckpoint: {stream.MaxStateBytes + 64<<10, wire.KindBadControl},
		wire.TStats:      {maxStatsBytes, wire.KindProtocol},
		wire.TAck:        {64 << 10, wire.KindProtocol},
		wire.TReady:      {64 << 10, wire.KindProtocol},
		wire.TCommit:     {64 << 10, wire.KindProtocol},
		wire.Type(200):   {64 << 10, wire.KindProtocol},
	} {
		attempt++
		c := dial(t, e.addr)
		c.hello(token("src", attempt), false)
		c.begin(typ, want.max+1, nil)
		c.expectError(want.kind)
	}
}

// TestFramesOfManyMembersAreRefused: small ones that decode to much more.
func TestFramesOfManyMembersAreRefused(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	attempt := 0
	ports := strings.Repeat(`"a":1,`, 1100) + `"output":0`
	for _, f := range []struct {
		typ     wire.Type
		payload string
		kind    string
	}{
		{wire.TStats, `{"metrics":[` + strings.Repeat("{},", 20000) + `{}]}`, wire.KindProtocol},
		{wire.TCheckpoint, `{"seq":1,"out":{` + ports + `}}`, wire.KindBadControl},
		{wire.TCheckpoint, `{"seq":1,"out":{` + ports[:6*800] + `"b":1},"OUT":{` + ports + `}}`, wire.KindBadControl},
		{wire.TReady, `{"seq":1,"held":{"sent":{` + ports + `}}}`, wire.KindProtocol},
	} {
		attempt++
		c := dial(t, e.addr)
		c.hello(token("src", attempt), false)
		require.NoError(t, wire.WriteFrame(c.conn, wire.Frame{Type: f.typ, Payload: []byte(f.payload)}))
		require.Contains(t, c.expectError(f.kind).Message, "members")
	}
	// A state may have as many as fit.
	c := dial(t, e.addr)
	c.hello(token("src", attempt+1), false)
	c.send(&wire.Checkpoint{Seq: 1, Out: map[string]uint64{"output": 0}, State: json.RawMessage("[" + strings.Repeat("1,", 100000) + "1]")})
	c.ping()
}

// TestMembersOfAShim: the frames with the most members a shim sends are far
// from maxMembers, and what its strings hold does not count.
func TestMembersOfAShim(t *testing.T) {
	ports := map[string]uint64{}
	for i := range 255 {
		ports[fmt.Sprintf(`p%d,,,,\",,`, i)] = 1 << 60
	}
	stats := &wire.Stats{Replayed: 1}
	for i := range 257 {
		stats.Metrics = append(stats.Metrics, wire.ExtMetric{Name: fmt.Sprintf(`latency{a=%d,b="\",c=3,d=4,e=5}`, i), Kind: names.ExtCounter, Value: 1})
	}
	for _, c := range []struct {
		msg  any
		want int
	}{
		{stats, 771},
		{&wire.Ready{Seq: 1, Held: &wire.Held{Start: 1, End: 2, Seq: 1, InputReceived: 1, Sent: ports}}, 259},
		{&wire.Commit{Seq: 1, Ports: ports}, 255},
		{&wire.Checkpoint{Seq: 1, In: 1, Out: ports, State: json.RawMessage(`{"a":",","b":2}`)}, 258},
	} {
		f, err := wire.Encode(c.msg)
		require.NoError(t, err)
		require.Equal(t, c.want, structuralCommas(f.Payload), "%T", c.msg)
		require.Nil(t, tooMany(f))
	}
	// The ports of a CHECKPOINT alone, when its state has many members.
	f, err := wire.Encode(&wire.Checkpoint{Seq: 1, Out: ports, State: json.RawMessage("[" + strings.Repeat("1,", 5000) + "1]")})
	require.NoError(t, err)
	require.Nil(t, tooMany(f))

	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.send(stats)
	c.ping()
}

// TestLargestFramesOfAShim: what a released shim may send at most is taken, and
// what it may send beyond a limit does not end its session.
func TestLargestFramesOfAShim(t *testing.T) {
	m, collect := testMetrics(t)
	nodes := pipeline(stream.ModeCheckpoint)
	e := newTestEnv(t, nodes, withMetrics(m), func(c *Config) { c.ProducerWindow = 1 << 20 })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.send(&wire.Data{Port: out, Bytes: payload(256<<10, 1)})
	c.waitAck(out, 256<<10)
	state := json.RawMessage(`"` + strings.Repeat("s", stream.MaxStateBytes-2) + `"`)
	c.send(&wire.Checkpoint{Seq: 1, Out: map[string]uint64{"output": 256 << 10}, State: state})
	line := rec.LogLine{Seq: 1, TS: time.Unix(1, 0), Level: "info", Msg: strings.Repeat("\x01", 64<<10) + "…[truncated 12345 bytes]"}
	c.send(&wire.LogBatch{Lines: []rec.LogLine{line}})
	var stats wire.Stats
	for i := range 257 {
		stats.Metrics = append(stats.Metrics, wire.ExtMetric{Name: fmt.Sprintf("%064d", i), Kind: names.ExtCounter, Value: 1.2345678901234567e-300})
	}
	c.send(&stats)
	c.ping()
	dropped := func() int64 {
		n, _ := value(collect(), names.HistoryDroppedMetric)
		return n
	}
	require.Zero(t, dropped())
	line.Msg = strings.Repeat("x", 10<<20)
	c.send(&wire.LogBatch{Lines: []rec.LogLine{line}})
	c.ping()
	require.EqualValues(t, 1, dropped())

	// A program's last words, however long, are reported, cut.
	c.send(&wire.ErrorMsg{Kind: wire.KindExit, Message: "unknown port " + strings.Repeat("\"", 5<<20), ExitCode: 3})
	e.eventually(func() bool {
		st, _ := e.srv.NodeStatus(testNS, testRun, "src")
		return st.LastError != nil
	}, "the error arrives")
	st, _ := e.srv.NodeStatus(testNS, testRun, "src")
	require.Equal(t, wire.KindExit, st.LastError.Kind)
	require.Equal(t, 3, st.LastError.ExitCode)
	require.True(t, strings.HasPrefix(st.LastError.Message, `unknown port """`))
	require.Less(t, len(st.LastError.Message), 64<<10)
}

// countedPuts is a heldPuts that counts what it keeps, and hands out copies of
// it, as a store elsewhere does.
type countedPuts struct {
	heldPuts
	kept atomic.Int64
}

func (s *countedPuts) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	err := s.heldPuts.PutIfAbsent(ctx, key, data, crc)
	if err == nil {
		s.kept.Add(int64(len(data)))
	}
	return err
}

func (s *countedPuts) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	data, crc, err := s.heldPuts.Get(ctx, key)
	return bytes.Clone(data), crc, err
}

// TestHeapStaysWithinWhatIsHeld measures the heap itself with everything in use
// that a run can use: streams with their windows full before a store that takes
// nothing, readers whose shims take nothing, and every connection in the middle
// of a frame, of the largest size taken or announced as 15 MiB. What is not
// counted (connections, goroutines, the state of the run, and what the test
// keeps) is below margin.
func TestHeapStaysWithinWhatIsHeld(t *testing.T) {
	const ports, size, margin = 3, 20 << 20, 8 << 20
	store := &countedPuts{heldPuts: heldPuts{Mem: objstore.NewMem()}}
	src := NodeSpec{ID: "src", Mode: stream.ModeReplay}
	nodes := []NodeSpec{src}
	for i := range ports {
		port := fmt.Sprintf("o%d", i)
		nodes[0].Outputs = append(nodes[0].Outputs, port)
		for j := range 3 {
			nodes = append(nodes, NodeSpec{ID: fmt.Sprintf("sink%d%d", i, j), Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: port}})
		}
	}
	budget := Config{}.reservation(RunTopology{Nodes: nodes}) + Config{}.withDefaults().loanBytes()
	e := newTestEnv(t, nodes, realSizes(store, budget, 0))
	data := payload(size+32<<20, 1)
	live := func() int64 {
		var m runtime.MemStats
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc) - store.kept.Load()
	}
	base := live()

	w := dial(t, e.addr)
	w.hello(token("src", 1), false)
	push := func(port uint8, off, end uint64) uint64 {
		for off < min(w.windows[port], end) {
			n := min(w.windows[port]-off, end-off, 256<<10)
			w.send(&wire.Data{Port: port, Offset: off, Bytes: data[off : off+n]})
			off += n
		}
		return off
	}
	var sent [ports + 1]uint64
	for p := uint8(1); p <= ports; p++ {
		for sent[p] < size {
			if sent[p] = push(p, sent[p], size); sent[p] < size {
				w.waitWindow(p, sent[p]+1)
			}
		}
	}
	for p := uint8(1); p <= ports; p++ {
		w.waitAck(p, size)
	}
	conns := []*testClient{w}
	for _, n := range nodes[1:] {
		c := dial(t, e.addr)
		c.hello(token(n.ID, 1), false)
		c.grant(size)
		conns = append(conns, c)
	}
	run := e.srv.lookupRun(testNS, testRun)
	e.eventually(func() bool {
		run.mu.Lock()
		defer run.mu.Unlock()
		for _, n := range nodes[1:] {
			if s := run.nodes[n.ID].sess; s == nil || len(s.chunks) < queuedChunks {
				return false
			}
		}
		return true
	}, "the readers are stuck")
	store.set(true)
	for quiet := 0; quiet < 3; quiet++ {
		for p := uint8(1); p <= ports; p++ {
			if next := push(p, sent[p], uint64(len(data))); next != sent[p] {
				sent[p], quiet = next, 0
			}
		}
		w.settle()
	}

	check := func(what string) {
		t.Helper()
		checkHeld(t, e.srv)
		reserved, _ := e.account()
		held, grown := reserved+e.lent(), live()-base
		t.Logf("%s: the heap grew by %s with %s held", what, mib(grown), mib(held))
		require.LessOrEqual(t, grown, held+margin, what)
	}
	check("windows full")
	require.Positive(t, e.lent())
	before := live()
	for _, c := range conns {
		c.begin(wire.TLog, maxHistoryFrame, data[:maxHistoryFrame-1])
	}
	e.eventually(func() bool { return live()-before > int64(len(conns))*(maxHistoryFrame-64<<10) }, "the frames have arrived")
	check("the largest frames")

	// Frames no shim sends, each on a connection of its own in place of the one
	// before. They are refused, or not kept.
	conns = conns[:0]
	for _, n := range nodes[1:] {
		c := dial(t, e.addr)
		c.hello(token(n.ID, 1), true)
		conns = append(conns, c)
	}
	before = live()
	for i, c := range conns {
		typ := []wire.Type{wire.TData, wire.TLog, wire.TError}[i%3]
		c.begin(typ, 15<<20, data[:15<<20-1]) // returns when it is taken, or refused
	}
	check("frames of 15 MiB")
	require.LessOrEqual(t, live()-before, int64(len(conns)*inboundBytes+margin))
	runtime.KeepAlive(data)
	store.set(false)
}
