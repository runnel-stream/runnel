package shim

import (
	"bytes"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/internal/history/rec"
	"runnel.stream/runnel/internal/wire"
)

// The run's history keeps the log lines of every node attempt: each plain
// line the program writes to stderr and each log control message (its
// level and msg), as the container log has them. A coordinator whose
// HELLO_ACK lists names.FeatureHistory is sent them in LOG frames on the
// session's connection, with the container's resource samples in SAMPLE
// frames (cgroup.go); any other coordinator is sent neither, and nothing
// is kept for it.
//
// Nothing here holds up the program or its data. Lines are buffered in
// the shim's loop, at most logBufferMax of them, the oldest dropped first
// and counted; the next LOG then starts with the line "history: dropped N
// log lines". LOGs are queued only while the connection's queue is under
// half full, so a coordinator that is slow or gone costs log lines, never
// stdout data. Lines are sent once logFlushBytes are buffered, every
// logFlushInterval, and when the session ends; at the end, what is still
// unwritten after historyExitBound is dropped, so that the closing frames
// (EOS, ERROR) wait no longer for it. The container log gets every line as
// before.
//
// Seq numbers the lines from 1, in the order they are sent, and the
// samples from 1 (separately): a pod runs one attempt of one node (or of
// one replica slot), so the shim's numbers are per attempt and slot, and
// two coordinators that both receive a chunk write the same key. The shim
// does not know its attempt or slot (the coordinator files the chunks
// under its session's), so it leaves them zero.

const (
	// logBufferMax bounds the log lines held, as lineSize counts them.
	logBufferMax = 4 << 20
	// logFlushBytes buffered make a LOG at once; it is also the most one
	// LOG carries.
	logFlushBytes = 256 << 10
	// logFlushInterval is the longest a line waits for its LOG.
	logFlushInterval = 5 * time.Second
	// maxLogLine is the most of one line kept; the rest is cut and
	// counted.
	maxLogLine = 64 << 10
	// maxLogLevel is the most of a log message's level kept.
	maxLogLevel = 32
	// lineOverhead is what lineSize adds to a line's text and level for
	// its other members as a LOG encodes them: the member names, a Seq of
	// up to 19 digits, a TS of up to 35 bytes, empty node and slot, a
	// one-digit attempt, the quotes and the comma (123 bytes), rounded up.
	lineOverhead = 128
	// historyExitBound bounds how long the end of a session waits for its
	// last LOG and SAMPLE frames to be written.
	historyExitBound = 5 * time.Second
)

// logBuffer holds the log lines not yet sent. It is owned by the shim's
// loop.
type logBuffer struct {
	lines   []rec.LogLine // lines[head:] are held, oldest first, without Seq
	head    int
	bytes   int   // lineSize of the held lines
	dropped int64 // lines dropped since the last take
	seq     int64 // the last Seq given
}

// lineSize is what a line counts for in the buffer and in a LOG: at least
// its size as encoded in a LOG's JSON, so that a LOG of logFlushBytes of
// lines encodes to about logFlushBytes, whatever the text holds.
func lineSize(l rec.LogLine) int { return jsonLen(l.Msg) + jsonLen(l.Level) + lineOverhead }

// jsonLen is at least the length of valid UTF-8 s as encoding/json writes
// it inside quotes: \n, \r, \t, \" and \\ take 2 bytes; every other
// control byte, <, > and & (escaped for HTML) take 6; U+2028 and U+2029
// take 6 instead of their 3; anything else is written as is.
func jsonLen(s string) int {
	n := len(s)
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t':
			n++
		case c < 0x20 || c == '<' || c == '>' || c == '&':
			n += 5
		case c == 0xe2 && i+2 < len(s) && s[i+1] == 0x80 && (s[i+2] == 0xa8 || s[i+2] == 0xa9):
			n += 3
		}
	}
	return n
}

// add buffers the line raw (without its newline) at ts, with level ("info"
// when empty), dropping the oldest lines beyond logBufferMax.
func (b *logBuffer) add(ts time.Time, level string, raw []byte) {
	if level == "" {
		level = "info"
	}
	if len(level) > maxLogLevel {
		level = level[:maxLogLevel]
	}
	l := rec.LogLine{TS: ts, Level: strings.ToValidUTF8(level, "�"), Msg: logText(raw)}
	b.lines = append(b.lines, l)
	b.bytes += lineSize(l)
	for b.bytes > logBufferMax {
		b.bytes -= lineSize(b.lines[b.head])
		b.lines[b.head] = rec.LogLine{}
		b.head++
		b.dropped++
	}
	if b.head > 1024 && b.head > len(b.lines)/2 {
		n := copy(b.lines, b.lines[b.head:])
		clear(b.lines[n:])
		b.lines, b.head = b.lines[:n], 0
	}
}

// logText is raw as a log line's text: without a trailing "\r", cut to
// maxLogLine bytes (at a rune boundary) with what was cut counted, and
// invalid UTF-8 replaced by U+FFFD.
func logText(raw []byte) string {
	raw = bytes.TrimSuffix(raw, []byte{'\r'})
	cut := 0
	if len(raw) > maxLogLine {
		n := maxLogLine
		for n > maxLogLine-utf8.UTFMax && !utf8.RuneStart(raw[n]) {
			n--
		}
		cut, raw = len(raw)-n, raw[:n]
	}
	s := strings.ToValidUTF8(string(raw), "�")
	if cut > 0 {
		s += fmt.Sprintf("…[truncated %d bytes]", cut)
	}
	return s
}

// size returns the bytes held, as lineSize counts them.
func (b *logBuffer) size() int { return b.bytes }

// empty reports whether there is nothing to send: no line, no drop.
func (b *logBuffer) empty() bool { return b.head == len(b.lines) && b.dropped == 0 }

// take numbers and returns the oldest held lines, at most max bytes of
// them (at least one line), led by the marker line of the lines dropped
// since the last take, if any (at now).
func (b *logBuffer) take(now time.Time, max int) []rec.LogLine {
	var out []rec.LogLine
	size := 0
	if b.dropped > 0 {
		m := rec.LogLine{TS: now, Level: "warn", Msg: fmt.Sprintf("history: dropped %d log lines", b.dropped)}
		b.seq++
		m.Seq = b.seq
		out, size, b.dropped = append(out, m), lineSize(m), 0
	}
	for b.head < len(b.lines) {
		l := b.lines[b.head]
		n := lineSize(l)
		if len(out) > 0 && size+n > max {
			break
		}
		b.seq++
		l.Seq = b.seq
		out, size = append(out, l), size+n
		b.lines[b.head] = rec.LogLine{}
		b.head++
		b.bytes -= n
	}
	if b.head == len(b.lines) {
		b.lines, b.head = b.lines[:0], 0
	}
	return out
}

// historyAttach takes the history feature of a new live connection's
// coordinator: without it, what is held is dropped and nothing more is
// kept until a coordinator lists it.
func (s *shim) historyAttach(on bool) {
	s.historyOn = on
	if !on {
		s.hist = logBuffer{seq: s.hist.seq}
		s.samp.held = nil
	}
	if s.histLast.IsZero() {
		now := s.o.now()
		s.histLast, s.samp.last = now, now
	}
	if s.samp.root == "" {
		s.samp.root = s.o.cgroupRoot
	}
	if on && s.o.GPU && !s.gpuSought {
		s.gpuSought = true
		if path := findNvidiaSMI(nvidiaDirs); path != "" {
			s.samp.gpu = newGPUSampler(path, s.logf)
		} else {
			s.logf("debug: no nvidia-smi in the container; no GPU samples")
		}
	}
}

// captureLog keeps ev for the run's history if it is a log line: plain
// text or a log message.
func (s *shim) captureLog(ev stderrLine) {
	if !s.historyOn || ev.err != nil {
		return
	}
	switch {
	case !ev.isCtl:
		s.hist.add(s.o.now(), "", ev.raw)
	case ev.ctl.Kind == KindLog:
		msg := ev.raw
		if ev.ctl.log.hasMsg {
			msg = []byte(ev.ctl.log.msg)
		}
		s.hist.add(s.o.now(), ev.ctl.log.level, msg)
	default:
		return
	}
	if s.hist.size() >= logFlushBytes {
		s.sendLogs(false)
	}
}

// passOn passes a stderr line the loop does not act on (plain text, a log
// or metric message) to the container log, the STATS aggregate and the
// run's history.
func (s *shim) passOn(ev stderrLine) {
	s.onMetric(ev)
	_, _ = s.o.Stderr.Write(append(ev.raw, '\n'))
	s.captureLog(ev)
}

// historyTick takes the sample that is due and sends what is due: a LOG
// once logFlushInterval has passed since the last, a SAMPLE once
// samplesPerFrame samples are held and the GPU reading of the newest, if
// one is under way, has ended (gpu.go).
func (s *shim) historyTick() {
	if !s.historyOn {
		return
	}
	now := s.o.now()
	s.samp.addGPUs()
	if now.Sub(s.samp.last) >= sampleInterval {
		s.samp.last = now
		if s.takeSample(now) {
			s.samp.gpu.start(s.samp.seq)
		}
	}
	if !s.samp.gpu.pending() {
		s.sendSamples(false)
	}
	if now.Sub(s.histLast) >= logFlushInterval {
		s.sendLogs(false)
	}
}

// takeSample takes a sample at now; false when it could not be read.
func (s *shim) takeSample(now time.Time) bool {
	ok := s.samp.sample(now)
	if s.o.sampled != nil {
		s.o.sampled()
	}
	return ok
}

// sendLogs queues the held log lines in LOGs on the live connection: all
// of them, or only while its queue is under half full.
func (s *shim) sendLogs(all bool) {
	if s.conn == nil || !s.historyOn {
		return
	}
	s.histLast = s.o.now()
	for !s.hist.empty() && (all || s.conn.pending() < maxQueued/2) {
		s.conn.send(&wire.LogBatch{Lines: s.hist.take(s.histLast, logFlushBytes)})
	}
}

// sendSamples queues the held samples on the live connection,
// samplesPerFrame to a SAMPLE, and the rest too when all is set.
func (s *shim) sendSamples(all bool) {
	if s.conn == nil || !s.historyOn {
		return
	}
	for n := len(s.samp.held); n >= samplesPerFrame || (all && n > 0); n = len(s.samp.held) {
		s.conn.send(&wire.SampleBatch{Samples: s.samp.take(samplesPerFrame)})
	}
}

// closeHistory ends the session's history, before its closing frames: the
// last sample is taken (once), everything held is queued, and the wait for
// it to be written is bounded by historyExitBound and by within, after
// which what is unwritten of it is dropped. It returns how long it took,
// which callers take off the bound of the session's close, so that a
// replica told to stop still ends within its pod's termination grace
// period.
func (s *shim) closeHistory(within time.Duration) time.Duration {
	if s.conn == nil || !s.historyOn {
		return 0
	}
	start := time.Now()
	s.samp.addGPUs()
	if !s.samp.final {
		s.samp.final = true
		s.takeSample(s.o.now())
	}
	s.sendSamples(true)
	s.sendLogs(true)
	s.conn.settle(min(historyExitBound, within), isHistoryFrame)
	return time.Since(start)
}

// isHistoryFrame reports whether t is a LOG or SAMPLE frame.
func isHistoryFrame(t wire.Type) bool { return t == wire.TLog || t == wire.TSample }
