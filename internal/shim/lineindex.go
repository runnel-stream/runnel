package shim

import "bytes"

// MaxIndexedLines bounds how many line ends a LineIndex retains. When more
// are observed the oldest are dropped and become unanswerable.
const MaxIndexedLines = 1 << 20

// LineIndex translates cumulative line counts to byte offsets for one byte
// stream. A line ends at an LF; offsets point just past it.
//
// Memory is bounded: at most maxLines line ends are retained (oldest dropped
// first), and Forget drops entries early. Line 0 and the most recent line end
// are always answerable regardless of retention.
//
// The zero value is ready to use. A LineIndex is not safe for concurrent use.
type LineIndex struct {
	bytes    uint64
	lines    uint64
	lastEnd  uint64   // offset just after line `lines`
	ends     []uint64 // ends[head:] are the retained ends of lines first..lines
	head     int
	closed   bool
	maxLines int // retention bound; 0 means MaxIndexedLines
}

// Write observes p, the next bytes of the stream. Writes may split lines
// anywhere. Calling Write after CloseTail is a programming error and panics.
func (x *LineIndex) Write(p []byte) {
	if x.closed {
		panic("shim: LineIndex.Write after CloseTail")
	}
	base := x.bytes
	for i := 0; ; {
		j := bytes.IndexByte(p[i:], '\n')
		if j < 0 {
			break
		}
		i += j + 1
		x.addEnd(base + uint64(i))
	}
	x.bytes += uint64(len(p))
}

// Bytes returns the total number of bytes observed.
func (x *LineIndex) Bytes() uint64 { return x.bytes }

// Lines returns the number of complete lines observed.
func (x *LineIndex) Lines() uint64 { return x.lines }

// CloseTail marks the end of the stream: bytes written after the last LF
// count as one final line ending at Bytes(). Without such a tail it changes
// no count. It is idempotent; Write must not be called afterwards.
func (x *LineIndex) CloseTail() {
	if x.closed {
		return
	}
	x.closed = true
	if x.bytes > x.lastEnd {
		x.addEnd(x.bytes)
	}
}

// OffsetOfLine returns the byte offset just after the n-th line (1-based);
// n == 0 yields 0. ok is false for lines not yet complete, forgotten, or
// dropped by the retention bound; the most recent line is always answerable.
func (x *LineIndex) OffsetOfLine(n uint64) (off uint64, ok bool) {
	switch {
	case n == 0:
		return 0, true
	case n > x.lines:
		return 0, false
	case n == x.lines:
		return x.lastEnd, true
	}
	first := x.firstRetained()
	if n < first {
		return 0, false
	}
	return x.ends[x.head+int(n-first)], true
}

// Forget drops the entries for lines at or below n. The most recent line end
// stays answerable.
func (x *LineIndex) Forget(n uint64) {
	first := x.firstRetained()
	if n < first {
		return
	}
	drop := n - first + 1
	if live := uint64(len(x.ends) - x.head); drop > live {
		drop = live
	}
	x.head += int(drop)
}

// firstRetained is the line number of ends[head] (or lines+1 if none).
func (x *LineIndex) firstRetained() uint64 {
	return x.lines - uint64(len(x.ends)-x.head) + 1
}

func (x *LineIndex) addEnd(off uint64) {
	limit := x.maxLines
	if limit <= 0 {
		limit = MaxIndexedLines
	}
	if x.head > 0 && len(x.ends) == cap(x.ends) && x.head >= len(x.ends)/2 {
		// Reclaim the dropped prefix instead of growing.
		n := copy(x.ends, x.ends[x.head:])
		x.ends = x.ends[:n]
		x.head = 0
	}
	x.ends = append(x.ends, off)
	x.lines++
	x.lastEnd = off
	if len(x.ends)-x.head > limit {
		x.head++
	}
}
