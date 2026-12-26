package objstore

import (
	"bytes"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

// readBody reads a body of its declared length into one buffer of exactly
// that size, and refuses a body of another length.
func TestReadBody(t *testing.T) {
	want := bytes.Repeat([]byte("segment!"), 1<<16)
	got, err := readBody(iotest.HalfReader(bytes.NewReader(want)), int64(len(want)))
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, len(want), cap(got), "one buffer of the declared size")

	got, err = readBody(strings.NewReader("abc"), -1)
	require.NoError(t, err)
	require.Equal(t, []byte("abc"), got)
	got, err = readBody(strings.NewReader(""), 0)
	require.NoError(t, err)
	require.Empty(t, got)

	_, err = readBody(strings.NewReader("ab"), 3)
	require.ErrorContains(t, err, "shorter")
	_, err = readBody(strings.NewReader("abcd"), 3)
	require.ErrorContains(t, err, "longer")
}

// A store that sends no Content-Length declares nothing: the body is read to
// its end, not held to a length of 0.
func TestBodySizeUnknown(t *testing.T) {
	require.Equal(t, int64(-1), bodySize(nil))
	n := int64(42)
	require.Equal(t, int64(42), bodySize(&n))
	zero := int64(0)
	require.Equal(t, int64(0), bodySize(&zero))

	want := []byte("a body without a declared length")
	got, err := readBody(bytes.NewReader(want), bodySize(nil))
	require.NoError(t, err)
	require.Equal(t, want, got)
}
