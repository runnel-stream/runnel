package soak

import (
	"crypto/sha256"
	"encoding/hex"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// The stream from any offset is the same as read from 0: the bytes are a
// function of (seed, offset) alone.
func TestFillFromAnyOffset(t *testing.T) {
	s := Source{Seed: 9, Line: 37}
	whole := make([]byte, 64<<10)
	s.Fill(whole, 0)
	rng := rand.New(rand.NewPCG(1, 2))
	for range 500 {
		off := rng.IntN(len(whole))
		n := rng.IntN(len(whole) - off + 1)
		got := make([]byte, n)
		s.Fill(got, uint64(off))
		require.Equal(t, whole[off:off+n], got, "offset %d, %d bytes", off, n)
	}
}

// Lines of Line bytes: lowercase letters, then an LF; seeds and lines
// differ.
func TestShape(t *testing.T) {
	s := Source{Seed: 3, Line: DefaultLine}
	b := make([]byte, 100*DefaultLine)
	s.Fill(b, 0)
	for i, c := range b {
		if i%DefaultLine == DefaultLine-1 {
			require.Equal(t, byte('\n'), c, "byte %d", i)
			continue
		}
		require.True(t, c >= 'a' && c <= 'z', "byte %d is %q", i, c)
	}
	require.NotEqual(t, b[:DefaultLine], b[DefaultLine:2*DefaultLine], "lines differ")
	other := make([]byte, len(b))
	Source{Seed: 4, Line: DefaultLine}.Fill(other, 0)
	require.NotEqual(t, b, other, "seeds differ")
}

// Digest is the SHA-256 of the stream's first n bytes, n not a multiple of
// the line or of the digest's buffer.
func TestDigest(t *testing.T) {
	const n = 3<<20 + 1001
	b := make([]byte, n)
	Source{Seed: 5, Line: DefaultLine}.Fill(b, 0)
	sum := sha256.Sum256(b)
	require.Equal(t, hex.EncodeToString(sum[:]), Digest(5, n))
	require.Equal(t, hex.EncodeToString(sum[:])+" 3146729\n", Result(Digest(5, n), n))
}

// Quantities as the soak's flags take them.
func TestQuantity(t *testing.T) {
	var q Quantity
	require.NoError(t, q.Set("16Mi"))
	require.Equal(t, Quantity(16<<20), q)
	require.NoError(t, q.Set("1000"))
	require.Equal(t, "1000", q.String())
	require.Error(t, q.Set("-1"))
	require.Error(t, q.Set("1.5"))
	require.Error(t, q.Set("x"))
}
