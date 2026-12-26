package shim

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLineIndexBasics(t *testing.T) {
	var x LineIndex
	x.Write([]byte("ab\ncd"))
	x.Write([]byte("e\n\nxyz"))
	require.EqualValues(t, 3, x.Lines())
	require.EqualValues(t, 11, x.Bytes())
	off, ok := x.OffsetOfLine(2)
	require.True(t, ok)
	require.EqualValues(t, 7, off)
	off, ok = x.OffsetOfLine(3)
	require.True(t, ok)
	require.EqualValues(t, 8, off) // empty line
	_, ok = x.OffsetOfLine(4)
	require.False(t, ok)
}

func TestLineIndexOffsetOfLineZero(t *testing.T) {
	var x LineIndex
	off, ok := x.OffsetOfLine(0)
	require.True(t, ok)
	require.EqualValues(t, 0, off)
	_, ok = x.OffsetOfLine(1)
	require.False(t, ok)
}

func TestLineIndexLineSpanningThreeWrites(t *testing.T) {
	var x LineIndex
	x.Write([]byte("ab"))
	x.Write([]byte("cd"))
	require.EqualValues(t, 0, x.Lines())
	x.Write([]byte("e\nf"))
	require.EqualValues(t, 1, x.Lines())
	off, ok := x.OffsetOfLine(1)
	require.True(t, ok)
	require.EqualValues(t, 6, off)
}

func TestLineIndexCRLF(t *testing.T) {
	var x LineIndex
	x.Write([]byte("a\r\nbb\r"))
	x.Write([]byte("\n"))
	require.EqualValues(t, 2, x.Lines())
	off, _ := x.OffsetOfLine(1)
	require.EqualValues(t, 3, off)
	off, _ = x.OffsetOfLine(2)
	require.EqualValues(t, 7, off)
}

func TestLineIndexEmptyLines(t *testing.T) {
	var x LineIndex
	x.Write([]byte("\n\n\n"))
	require.EqualValues(t, 3, x.Lines())
	for n := uint64(1); n <= 3; n++ {
		off, ok := x.OffsetOfLine(n)
		require.True(t, ok)
		require.Equal(t, n, off)
	}
}

func TestLineIndexUnterminatedTail(t *testing.T) {
	var x LineIndex
	x.Write([]byte("ab\ncd"))
	x.Write([]byte("e\n\nxyz"))
	x.CloseTail()
	require.EqualValues(t, 4, x.Lines())
	require.EqualValues(t, 11, x.Bytes())
	off, ok := x.OffsetOfLine(4)
	require.True(t, ok)
	require.EqualValues(t, 11, off)
	off, ok = x.OffsetOfLine(3)
	require.True(t, ok)
	require.EqualValues(t, 8, off)

	x.CloseTail() // idempotent
	require.EqualValues(t, 4, x.Lines())
	off, ok = x.OffsetOfLine(4)
	require.True(t, ok)
	require.EqualValues(t, 11, off)
}

func TestLineIndexCloseTailWithoutTail(t *testing.T) {
	var x LineIndex
	x.Write([]byte("a\nb\n"))
	x.CloseTail()
	require.EqualValues(t, 2, x.Lines())
	require.EqualValues(t, 4, x.Bytes())
	_, ok := x.OffsetOfLine(3)
	require.False(t, ok)

	var empty LineIndex
	empty.CloseTail()
	require.EqualValues(t, 0, empty.Lines())
}

func TestLineIndexWriteAfterCloseTailPanics(t *testing.T) {
	var x LineIndex
	x.Write([]byte("a"))
	x.CloseTail()
	require.Panics(t, func() { x.Write([]byte("b\n")) })
}

func TestLineIndexForget(t *testing.T) {
	var x LineIndex
	x.Write([]byte("ab\ncd"))
	x.Write([]byte("e\n\nxyz"))
	x.Forget(2)
	_, ok := x.OffsetOfLine(2)
	require.False(t, ok)
	_, ok = x.OffsetOfLine(1)
	require.False(t, ok)
	off, ok := x.OffsetOfLine(3)
	require.True(t, ok)
	require.EqualValues(t, 8, off)
	off, ok = x.OffsetOfLine(0)
	require.True(t, ok)
	require.EqualValues(t, 0, off)

	// New lines after Forget are indexed normally.
	x.Write([]byte("\n"))
	off, ok = x.OffsetOfLine(4)
	require.True(t, ok)
	require.EqualValues(t, 12, off)
	off, ok = x.OffsetOfLine(3)
	require.True(t, ok)
	require.EqualValues(t, 8, off)
}

func TestLineIndexForgetAllKeepsMostRecent(t *testing.T) {
	var x LineIndex
	x.Write([]byte("a\nb\n"))
	x.Forget(100)
	_, ok := x.OffsetOfLine(1)
	require.False(t, ok)
	off, ok := x.OffsetOfLine(2)
	require.True(t, ok)
	require.EqualValues(t, 4, off)
	require.EqualValues(t, 2, x.Lines())
}

func TestLineIndexRetentionBound(t *testing.T) {
	x := LineIndex{maxLines: 4}
	for i := 0; i < 10; i++ {
		x.Write([]byte("ab\n")) // line i+1 ends at 3*(i+1)
	}
	require.EqualValues(t, 10, x.Lines())
	_, ok := x.OffsetOfLine(6)
	require.False(t, ok)
	for n := uint64(7); n <= 10; n++ {
		off, ok := x.OffsetOfLine(n)
		require.True(t, ok, n)
		require.Equal(t, 3*n, off)
	}
	x.Forget(10)
	off, ok := x.OffsetOfLine(10)
	require.True(t, ok)
	require.EqualValues(t, 30, off)
	_, ok = x.OffsetOfLine(9)
	require.False(t, ok)
}

func TestLineIndexRetentionBoundSingleWrite(t *testing.T) {
	x := LineIndex{maxLines: 4}
	x.Write([]byte("a\na\na\na\na\na\na\na\na\na\n"))
	_, ok := x.OffsetOfLine(6)
	require.False(t, ok)
	for n := uint64(7); n <= 10; n++ {
		off, ok := x.OffsetOfLine(n)
		require.True(t, ok, n)
		require.Equal(t, 2*n, off)
	}
}

func TestLineIndexRetentionLongRunStaysBounded(t *testing.T) {
	x := LineIndex{maxLines: 8}
	for i := 0; i < 10000; i++ {
		x.Write([]byte("z\n"))
	}
	require.LessOrEqual(t, cap(x.ends), 32)
	for n := uint64(9993); n <= 10000; n++ {
		off, ok := x.OffsetOfLine(n)
		require.True(t, ok, n)
		require.Equal(t, 2*n, off)
	}
	_, ok := x.OffsetOfLine(9992)
	require.False(t, ok)
}

func TestLineIndexDefaultBound(t *testing.T) {
	require.Equal(t, 1<<20, MaxIndexedLines)
}

func TestLineIndexWriteSteadyStateDoesNotAllocate(t *testing.T) {
	x := LineIndex{maxLines: 8}
	chunk := []byte("a\nbb\nccc\n\n")
	for i := 0; i < 100; i++ {
		x.Write(chunk)
	}
	allocs := testing.AllocsPerRun(1000, func() { x.Write(chunk) })
	require.Zero(t, allocs)
}
