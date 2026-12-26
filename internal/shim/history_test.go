package shim

import (
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history/rec"
	"runnel.stream/runnel/internal/wire"
)

func t0() time.Time { return time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC) }

// newHistoryProxy is a frameProxy whose coordinator lists
// names.FeatureHistory.
func newHistoryProxy(t *testing.T, target string) *frameProxy {
	p := newFrameProxy(t, target, false)
	p.history = true
	return p
}

// logs returns the LOG frames the shim has sent so far.
func (p *frameProxy) logs(t *testing.T) []*wire.LogBatch {
	t.Helper()
	var out []*wire.LogBatch
	for _, f := range p.sent() {
		if f.Type == wire.TLog {
			m, err := wire.Decode(f)
			require.NoError(t, err)
			out = append(out, m.(*wire.LogBatch))
		}
	}
	return out
}

// lines returns the log lines of every LOG frame so far, in order.
func (p *frameProxy) lines(t *testing.T) []rec.LogLine {
	t.Helper()
	var out []rec.LogLine
	for _, b := range p.logs(t) {
		out = append(out, b.Lines...)
	}
	return out
}

// samples returns the SAMPLE frames the shim has sent so far.
func (p *frameProxy) samples(t *testing.T) []*wire.SampleBatch {
	t.Helper()
	var out []*wire.SampleBatch
	for _, f := range p.sent() {
		if f.Type == wire.TSample {
			m, err := wire.Decode(f)
			require.NoError(t, err)
			out = append(out, m.(*wire.SampleBatch))
		}
	}
	return out
}

// types returns the types of the frames the shim has sent, of those in
// keep.
func (p *frameProxy) types(keep ...wire.Type) []wire.Type {
	var out []wire.Type
	for _, f := range p.sent() {
		for _, k := range keep {
			if f.Type == k {
				out = append(out, f.Type)
			}
		}
	}
	return out
}

// msgs returns the messages of lines.
func msgs(lines []rec.LogLine) []string {
	out := make([]string, len(lines))
	for i, l := range lines {
		out[i] = l.Msg
	}
	return out
}

// requireSeqs checks that lines are numbered 1, 2, ... in order.
func requireSeqs(t *testing.T, lines []rec.LogLine) {
	t.Helper()
	for i, l := range lines {
		require.Equal(t, int64(i+1), l.Seq, "line %d: %q", i, l.Msg)
	}
}

// waitFile is a shell fragment that waits for path to exist.
func shWaitFile(path string) string {
	return fmt.Sprintf(`while [ ! -e %s ]; do sleep 0.01; done`, path)
}

func TestLogBufferSanitises(t *testing.T) {
	var b logBuffer
	huge := strings.Repeat("a", maxLogLine+1000)
	b.add(t0(), "", []byte("plain\r"))
	b.add(t0(), "warn", []byte("bad \xff\xfe bytes"))
	b.add(t0(), "", []byte(huge))
	euros := strings.Repeat("€", maxLogLine/3+10) // 65565 bytes; 65536 falls inside a rune
	b.add(t0(), "", []byte(euros))
	got := b.take(t0(), logFlushBytes*4)
	require.Len(t, got, 4)
	requireSeqs(t, got)
	require.Equal(t, rec.LogLine{Seq: 1, TS: t0(), Level: "info", Msg: "plain"}, got[0])
	require.Equal(t, "warn", got[1].Level)
	require.Equal(t, "bad � bytes", got[1].Msg)
	require.Equal(t, strings.Repeat("a", maxLogLine)+"…[truncated 1000 bytes]", got[2].Msg)
	// Cut at the rune boundary before 64 KiB, the cut counted from there.
	require.Equal(t, euros[:maxLogLine-1]+"…[truncated 30 bytes]", got[3].Msg)
	require.True(t, utf8.ValidString(got[3].Msg))
	require.True(t, b.empty())
	require.Zero(t, b.size())
}

// The buffer keeps at most logBufferMax: the oldest lines go, counted, and
// the next take starts with the marker line; Seq has no gap.
func TestLogBufferDropsOldest(t *testing.T) {
	var b logBuffer
	b.add(t0(), "", []byte("before"))
	require.Len(t, b.take(t0(), logFlushBytes), 1)
	line := strings.Repeat("x", 1000)
	const n = 10_000 // ~10 MiB
	for i := range n {
		b.add(t0(), "", fmt.Appendf(nil, "%05d %s", i, line))
		require.LessOrEqual(t, b.size(), logBufferMax)
	}
	require.Greater(t, b.dropped, int64(0))
	dropped := b.dropped
	var got []rec.LogLine
	for !b.empty() {
		chunk := b.take(t0().Add(time.Second), logFlushBytes)
		require.NotEmpty(t, chunk)
		size := 0
		for _, l := range chunk {
			size += lineSize(l)
		}
		require.LessOrEqual(t, size, logFlushBytes, "a chunk is at most logFlushBytes")
		got = append(got, chunk...)
	}
	require.Equal(t, fmt.Sprintf("history: dropped %d log lines", dropped), got[0].Msg)
	require.Equal(t, "warn", got[0].Level)
	require.Equal(t, int64(2), got[0].Seq, "numbered after the lines taken before")
	for i, l := range got {
		require.Equal(t, int64(i+2), l.Seq)
	}
	require.Equal(t, int64(n), dropped+int64(len(got)-1), "every line is either kept or counted")
	require.True(t, strings.HasPrefix(got[len(got)-1].Msg, fmt.Sprintf("%05d ", n-1)), "the newest line is kept")
	require.Zero(t, b.dropped)

	// A drop with nothing kept still reports itself.
	b.dropped = 3
	got = b.take(t0(), logFlushBytes)
	require.Equal(t, []string{"history: dropped 3 log lines"}, msgs(got))
	require.True(t, b.empty())
}

// The shim sends its program's plain stderr lines and log messages, in
// order, numbered from 1, before its EOS; metric and other control lines
// are not log lines. The container log is unchanged.
func TestShimSendsLogFrames(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output", "other")})
	p := newHistoryProxy(t, e.addr)
	lines := []string{
		"plain one",
		control(KindLog, `,"level":"warn","msg":"slow"`),
		metricLine("rows", "counter", 2),
		control(KindRoute, `,"port":"other","lines":1`),
		control(KindLog, `,"msg":"no level"`),
		control(KindLog, `,"level":"error","msg":{"a":1}`),
		"plain two",
	}
	script := ""
	for _, l := range lines {
		script += fmt.Sprintf("echo '%s' >&2; ", l)
	}
	r := e.runWith(Options{Token: token("src", 1), Command: sh(script + "echo x"), CoordinatorAddr: p.addr()})
	r.requireExit(0)
	got := p.lines(t)
	requireSeqs(t, got)
	require.Equal(t, []string{"plain one", "slow", "no level", lines[5], "plain two"}, msgs(got))
	levels := make([]string, len(got))
	for i, l := range got {
		levels[i] = l.Level
		require.False(t, l.TS.IsZero())
		require.Empty(t, l.Node, "the coordinator files lines under its session")
	}
	require.Equal(t, []string{"info", "warn", "info", "error", "info"}, levels)
	require.Equal(t, []wire.Type{wire.TLog, wire.TEOS, wire.TEOS}, p.types(wire.TLog, wire.TEOS), "LOG before the EOSes")
	// Container log: every line but the route, as before.
	var want string
	for i, l := range lines {
		if i != 3 {
			want += l + "\n"
		}
	}
	require.Contains(t, r.stderr.String(), want)
	require.Equal(t, "x\n", string(e.content("src", "other")))
}

// Lines are sent once 256 KiB are buffered, once 5 s have passed since
// the last LOG, and when the node ends; not otherwise.
func TestShimLogFlushTriggers(t *testing.T) {
	t.Run("256KiB", func(t *testing.T) {
		e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
		p := newHistoryProxy(t, e.addr)
		clk := newFakeClock()
		marker := filepath.Join(t.TempDir(), "go")
		// 300 lines of 1 KiB: over logFlushBytes.
		script := fmt.Sprintf(`i=0; while [ $i -lt 300 ]; do printf '%%01024d\n' $i >&2; i=$((i+1)); done; %s; echo out`, shWaitFile(marker))
		r := e.runWith(Options{Token: token("src", 1), Command: sh(script), CoordinatorAddr: p.addr(), now: clk.now})
		e.eventually(func() bool { return len(p.logs(t)) >= 1 }, "a LOG at 256 KiB")
		require.Greater(t, len(p.lines(t)), 200)
		require.NoError(t, os.WriteFile(marker, nil, 0o600))
		r.requireExit(0)
		got := p.lines(t)
		require.Len(t, got, 300)
		requireSeqs(t, got)
	})
	t.Run("5s", func(t *testing.T) {
		e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
		p := newHistoryProxy(t, e.addr)
		clk := newFakeClock()
		marker := filepath.Join(t.TempDir(), "go")
		script := fmt.Sprintf(`echo first >&2; %s; echo second >&2; echo out`, shWaitFile(marker))
		r := e.runWith(Options{Token: token("src", 1), Command: sh(script), CoordinatorAddr: p.addr(), now: clk.now})
		e.eventually(func() bool { return strings.Contains(r.stderr.String(), "first") }, "first line")
		clk.advance(4 * time.Second)
		time.Sleep(3 * ackInterval)
		require.Empty(t, p.logs(t), "LOG before 5 s")
		clk.advance(time.Second)
		e.eventually(func() bool { return len(p.logs(t)) == 1 }, "LOG after 5 s")
		require.Equal(t, []string{"first"}, msgs(p.lines(t)))
		require.NoError(t, os.WriteFile(marker, nil, 0o600))
		r.requireExit(0)
		require.Equal(t, []string{"first", "second"}, msgs(p.lines(t)))
		require.Len(t, p.logs(t), 2)
	})
	t.Run("exit", func(t *testing.T) {
		e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
		p := newHistoryProxy(t, e.addr)
		clk := newFakeClock()
		r := e.runWith(Options{Token: token("src", 1), Command: sh(`echo last >&2; echo out`), CoordinatorAddr: p.addr(), now: clk.now})
		r.requireExit(0)
		require.Equal(t, []string{"last"}, msgs(p.lines(t)))
		require.Equal(t, []wire.Type{wire.TLog, wire.TEOS}, p.types(wire.TLog, wire.TEOS))
	})
	t.Run("failure", func(t *testing.T) {
		// A failing attempt's lines go before its closing ERROR.
		e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
		p := newHistoryProxy(t, e.addr)
		clk := newFakeClock()
		r := e.runWith(Options{Token: token("src", 1), Command: sh(`echo dying >&2; exit 3`), CoordinatorAddr: p.addr(), now: clk.now})
		r.requireExit(3)
		require.Equal(t, []string{"dying"}, msgs(p.lines(t)))
		require.Equal(t, []wire.Type{wire.TLog, wire.TError}, p.types(wire.TLog, wire.TError))
	})
}

// Review focus 1: a coordinator that does not read. The program is never
// held up by its stderr, the shim keeps at most 4 MiB of lines, dropping
// the oldest, and once the coordinator reads again the marker line says
// how many were dropped; every line is either sent or counted, and the
// stdout data arrives whole.
func TestShimLogBufferDropsOldest(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newHistoryProxy(t, e.addr)
	p.paused.Store(true)
	dir := t.TempDir()
	written := filepath.Join(dir, "written")
	const n = 12_000 // 12 MiB of 1 KiB lines
	script := fmt.Sprintf(`yes "$(printf '%%01023d' 0)" | head -n %d >&2; touch %s; head -c 300000 /dev/zero`, n, written)
	r := e.runWith(Options{Token: token("src", 1), Command: sh(script), CoordinatorAddr: p.addr()})
	e.eventually(func() bool { _, err := os.Stat(written); return err == nil }, "the program wrote all its stderr while the coordinator does not read")
	p.paused.Store(false)
	r.requireExit(0)
	require.Equal(t, 300000, len(e.content("src", "output")))
	require.Equal(t, n, strings.Count(r.stderr.String(), strings.Repeat("0", 1023)+"\n"), "the container log has every line")

	got := p.lines(t)
	requireSeqs(t, got)
	var dropped, kept int
	for _, l := range got {
		if strings.HasPrefix(l.Msg, "history: dropped ") {
			var d int
			_, err := fmt.Sscanf(l.Msg, "history: dropped %d log lines", &d)
			require.NoError(t, err)
			dropped += d
			continue
		}
		kept++
	}
	require.Greater(t, dropped, 0, "lines were dropped")
	require.Equal(t, n, kept+dropped, "every line is either sent or counted")
}

// Review focus 4: huge and binary lines. A line over 64 KiB is cut, with
// how much was cut; invalid UTF-8 is replaced; the data flows.
func TestShimLogHugeAndBinaryLines(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newHistoryProxy(t, e.addr)
	const huge = 200 << 10
	script := fmt.Sprintf(`head -c %d /dev/zero | tr '\0' a >&2; echo >&2; printf 'bin \377\376\000x\n' >&2; head -c 1000000 /dev/zero`, huge)
	r := e.runWith(Options{Token: token("src", 1), Command: sh(script), CoordinatorAddr: p.addr()})
	r.requireExit(0)
	require.Equal(t, 1000000, len(e.content("src", "output")))
	got := p.lines(t)
	require.Len(t, got, 2)
	require.Equal(t, strings.Repeat("a", maxLogLine)+fmt.Sprintf("…[truncated %d bytes]", huge-maxLogLine), got[0].Msg)
	require.Equal(t, "bin �\x00x", got[1].Msg)
	for _, l := range got {
		require.True(t, utf8.ValidString(l.Msg))
	}
	require.Contains(t, r.stderr.String(), "bin \377\376\000x\n", "the container log has the line as written")
}

// An old coordinator (no names.FeatureHistory in its HELLO_ACK) gets no
// LOG or SAMPLE frame; the shim lists the feature in its HELLO.
func TestShimNoHistoryFeature(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newFrameProxy(t, e.addr, false)
	p.noHistory = true
	root := t.TempDir()
	writeCgroup(t, root, map[string]string{"memory.current": "1", "memory.max": "max", "cpu.stat": cpuStat})
	r := e.runWith(Options{Token: token("src", 1), Command: sh(`echo plain >&2; echo '{"runnel":"log","msg":"m"}' >&2; echo out`),
		CoordinatorAddr: p.addr(), cgroupRoot: root})
	r.requireExit(0)
	require.Empty(t, p.types(wire.TLog, wire.TSample))
	h, err := wire.Decode(p.sent()[0])
	require.NoError(t, err)
	require.Contains(t, h.(*wire.Hello).Features, "history")
	require.Contains(t, r.stderr.String(), "plain\n")
}

// Samples are taken every 30 s and sent 10 to a frame (every 5 minutes),
// and the rest, with a last sample, when the node ends.
func TestSampleFlushEvery5Min(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newHistoryProxy(t, e.addr)
	clk := newFakeClock()
	root := t.TempDir()
	writeCgroup(t, root, map[string]string{"memory.current": "100", "memory.peak": "200", "memory.max": "1000", "cpu.stat": cpuStat})
	marker := filepath.Join(t.TempDir(), "go")
	var taken atomic.Int64
	r := e.runWith(Options{Token: token("src", 1), Command: sh(shWaitFile(marker) + "; echo out"), CoordinatorAddr: p.addr(),
		now: clk.now, cgroupRoot: root, sampled: func() { taken.Add(1) }})
	time.Sleep(3 * ackInterval)
	require.Zero(t, taken.Load(), "no sample before 30 s")
	for i := 1; i <= samplesPerFrame; i++ {
		require.Empty(t, p.samples(t), "no SAMPLE before %d samples", samplesPerFrame)
		clk.advance(sampleInterval)
		e.eventually(func() bool { return taken.Load() == int64(i) }, fmt.Sprintf("sample %d", i))
	}
	e.eventually(func() bool { return len(p.samples(t)) == 1 }, "a SAMPLE of 10")
	b := p.samples(t)[0]
	require.Len(t, b.Samples, samplesPerFrame)
	for i, s := range b.Samples {
		require.Equal(t, int64(i+1), s.Seq)
		require.True(t, clk.now().Add(time.Duration(i+1-samplesPerFrame)*sampleInterval).Equal(s.TS), "sample %d at its time", i)
		s.TS = time.Time{}
		require.Equal(t, rec.Sample{Seq: s.Seq, MemCurrent: 100, MemPeak: 200, MemLimit: 1000, CPUSeconds: 2.5}, s)
	}
	clk.advance(sampleInterval / 2)
	require.NoError(t, os.WriteFile(marker, nil, 0o600))
	r.requireExit(0)
	all := p.samples(t)
	require.Len(t, all, 2)
	require.Len(t, all[1].Samples, 1, "the last sample, at the end")
	require.Equal(t, int64(samplesPerFrame+1), all[1].Samples[0].Seq)
	require.Equal(t, []wire.Type{wire.TSample, wire.TSample, wire.TEOS}, p.types(wire.TSample, wire.TEOS))
}

// The end of a session waits at most its bound for its LOG and SAMPLE
// frames: those still unwritten then are dropped, and the closing frames
// queued after them are written next.
func TestConnSettleDropsHistory(t *testing.T) {
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	c := newConn(a, 1, make(chan any), done, t.Logf)
	for i := range 5 {
		c.send(&wire.LogBatch{Lines: []rec.LogLine{{Seq: int64(i + 1), Msg: "x"}}})
	}
	c.send(&wire.SampleBatch{Samples: []rec.Sample{{Seq: 1}}})
	start := time.Now()
	c.settle(100*time.Millisecond, isHistoryFrame) // nobody reads b
	require.Less(t, time.Since(start), 2*time.Second)
	c.send(&wire.EOS{Port: 1, Bytes: 3})
	var types []wire.Type
	for {
		f, err := wire.ReadFrame(b)
		require.NoError(t, err)
		types = append(types, f.Type)
		if f.Type == wire.TEOS {
			break
		}
	}
	// The frame being written when the bound passed still goes.
	require.Equal(t, []wire.Type{wire.TLog, wire.TEOS}, types)

	// A connection that keeps up is waited for, and nothing is dropped.
	a2, b2 := net.Pipe()
	t.Cleanup(func() { _ = a2.Close(); _ = b2.Close() })
	c2 := newConn(a2, 2, make(chan any), done, t.Logf)
	got := make(chan []wire.Type, 1)
	go func() {
		var ts []wire.Type
		for {
			f, err := wire.ReadFrame(b2)
			if err != nil {
				got <- ts
				return
			}
			ts = append(ts, f.Type)
			if f.Type == wire.TEOS {
				got <- ts
				return
			}
		}
	}()
	for range 3 {
		c2.send(&wire.LogBatch{Lines: []rec.LogLine{{Msg: "y"}}})
	}
	c2.settle(5*time.Second, isHistoryFrame)
	require.Zero(t, c2.pending())
	c2.send(&wire.EOS{Port: 1})
	require.Equal(t, []wire.Type{wire.TLog, wire.TLog, wire.TLog, wire.TEOS}, <-got)
}

// nastyTexts are log texts whose JSON is much longer than they are.
var nastyTexts = map[string]string{
	"nul":   strings.Repeat("\x00", 1000),
	"html":  strings.Repeat("<a>&", 250),
	"ctl":   strings.Repeat("\x01\x1f\b\f", 250),
	"quote": strings.Repeat(`"\`, 500),
	"ws":    strings.Repeat("\n\r\t", 333),
	"lsep":  strings.Repeat("  ", 200),
	"mixed": "plain é € � <x> \x00 \"q\"   end",
}

// lineSize is at least what a line takes in a LOG's JSON, at the longest
// Seq and TS.
func TestLineSizeCoversEncoding(t *testing.T) {
	empty, err := wire.Encode(&wire.LogBatch{Lines: []rec.LogLine{}})
	require.NoError(t, err)
	ts := time.Date(2026, 12, 10, 8, 0, 0, 123456789, time.FixedZone("x", 5*3600+1800))
	for name, text := range nastyTexts {
		for _, level := range []string{"info", "<&>", "\x00"} {
			l := rec.LogLine{Seq: math.MaxInt64, TS: ts, Level: level, Msg: text}
			f, err := wire.Encode(&wire.LogBatch{Lines: []rec.LogLine{l}})
			require.NoError(t, err)
			require.LessOrEqual(t, len(f.Payload)-len(empty.Payload)+1, lineSize(l), "%s/%q", name, level) // +1: the comma
		}
	}
}

// Review focus 4: a LOG encodes to about logFlushBytes whatever its lines
// hold (NULs and HTML characters are escaped to 6 bytes), and never to more
// than the half of the connection's queue that LOGs leave to DATA.
func TestLogFramesBoundedWhateverTheText(t *testing.T) {
	for name, text := range nastyTexts {
		var b logBuffer
		for range 1100 {
			b.add(t0(), "", []byte(text))
		}
		for !b.empty() {
			f, err := wire.Encode(&wire.LogBatch{Lines: b.take(t0(), logFlushBytes)})
			require.NoError(t, err)
			require.LessOrEqual(t, len(f.Payload), logFlushBytes+64, name)
		}
	}
	// One line of the longest kept text, all NULs: alone in its LOG, and
	// within the reserve.
	var b logBuffer
	b.add(t0(), "", make([]byte, 2*maxLogLine))
	f, err := wire.Encode(&wire.LogBatch{Lines: b.take(t0(), logFlushBytes)})
	require.NoError(t, err)
	require.Less(t, len(f.Payload), maxQueued/2)
}

// A coordinator that does not read: however many NUL lines are held, the
// LOGs queued leave the connection's queue below maxQueued, so stdout DATA
// is still queued (pumpPorts sends while the queue is not full).
func TestLogsLeaveRoomForData(t *testing.T) {
	for _, line := range [][]byte{make([]byte, 1000), make([]byte, 2*maxLogLine), []byte(strings.Repeat("<", 1000))} {
		a, b := net.Pipe() // nobody reads b
		done := make(chan struct{})
		s := &shim{o: Options{}.withDefaults()}
		s.conn = newConn(a, 1, make(chan any), done, t.Logf)
		s.historyOn = true
		for s.hist.size() < logBufferMax-lineSize(rec.LogLine{Msg: logText(line), Level: "info"}) {
			s.hist.add(t0(), "", line)
		}
		for range 10 { // the 256 KiB trigger and ticks, again and again
			s.sendLogs(false)
		}
		require.Greater(t, s.conn.pending(), 0)
		require.False(t, s.conn.full(), "line of %d bytes: %d bytes queued", len(line), s.conn.pending())
		require.Less(t, s.conn.pending(), maxQueued-stdoutChunk)
		s.conn.abort()
		close(done)
		_ = b.Close()
	}
}

// End to end: 256 KiB of NUL lines and of '<' lines; every LOG stays
// within logFlushBytes, and the data arrives whole.
func TestShimLogFramesEncodedSize(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newHistoryProxy(t, e.addr)
	script := `i=0; while [ $i -lt 256 ]; do head -c 1023 /dev/zero >&2; echo >&2; i=$((i+1)); done; ` +
		`i=0; while [ $i -lt 256 ]; do head -c 1023 /dev/zero | tr '\0' '<' >&2; echo >&2; i=$((i+1)); done; head -c 2000000 /dev/zero`
	r := e.runWith(Options{Token: token("src", 1), Command: sh(script), CoordinatorAddr: p.addr()})
	r.requireExit(0)
	require.Equal(t, 2000000, len(e.content("src", "output")))
	n := 0
	for _, f := range p.sent() {
		if f.Type == wire.TLog {
			require.LessOrEqual(t, len(f.Payload), logFlushBytes+64)
		}
	}
	for _, l := range p.lines(t) {
		require.Len(t, l.Msg, 1023)
		n++
	}
	require.Equal(t, 512, n)
}
