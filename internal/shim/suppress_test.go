package shim

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/wire"
)

// segsOf cuts data into segments of the given lengths with their CRCs.
func segsOf(data []byte, lens ...uint64) []wire.SegmentRef {
	var segs []wire.SegmentRef
	var off uint64
	for _, n := range lens {
		segs = append(segs, wire.SegmentRef{Start: off, Len: n, CRC: wire.CRC32C(data[off : off+n])})
		off += n
	}
	return segs
}

func randBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	rng.Read(b)
	return b
}

// feed writes data to s in the given chunk sizes (the remainder last) and
// returns the concatenated pass-through.
func feed(t *testing.T, s *Suppressor, data []byte, sizes ...int) ([]byte, error) {
	t.Helper()
	var out []byte
	for len(data) > 0 {
		n := len(data)
		if len(sizes) > 0 {
			n, sizes = min(sizes[0], n), sizes[1:]
		}
		pass, err := s.Write(data[:n])
		if err != nil {
			return out, err
		}
		out = append(out, pass...)
		data = data[n:]
	}
	return out, nil
}

func TestSuppressMatching(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	data := randBytes(rng, 2800)
	s := NewSuppressor(2500, segsOf(data, 1024, 1024, 452))
	out, err := feed(t, s, data, 1, 700, 333, 1000, 7, 600, 13)
	require.NoError(t, err)
	require.Equal(t, data[2500:], out)
	require.True(t, s.Done())
	require.EqualValues(t, 2500, s.Suppressed())
	require.NoError(t, s.Close())
}

func TestSuppressMismatch(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	data := randBytes(rng, 2800)
	segs := segsOf(data, 1024, 1024, 452)
	data[1500] ^= 1
	s := NewSuppressor(2500, segs)
	var fed int
	var err error
	for fed < len(data) && err == nil {
		n := min(64, len(data)-fed) // 2048 is a chunk boundary
		_, err = s.Write(data[fed : fed+n])
		fed += n
	}
	require.ErrorIs(t, err, ErrNonDeterministic)
	require.LessOrEqual(t, fed, 2048)
	require.ErrorContains(t, err, "[1024,2048)")
	_, err2 := s.Write(data[fed:])
	require.Equal(t, err, err2) // sticky
	require.Equal(t, err, s.Close())
	require.False(t, s.Done())
}

func TestSuppressShortOutput(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	data := randBytes(rng, 2500)
	s := NewSuppressor(2500, segsOf(data, 1024, 1024, 452))
	out, err := feed(t, s, data[:2000], 999)
	require.NoError(t, err)
	require.Empty(t, out)
	require.False(t, s.Done())
	require.EqualValues(t, 2000, s.Suppressed())
	require.ErrorIs(t, s.Close(), ErrNonDeterministic)
}

func TestSuppressNothingReleased(t *testing.T) {
	s := NewSuppressor(0, nil)
	require.True(t, s.Done())
	pass, err := s.Write([]byte("hello"))
	require.NoError(t, err)
	require.Equal(t, "hello", string(pass))
	require.NoError(t, s.Close())
}

func TestSuppressWriteSpansThreeBoundaries(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	data := randBytes(rng, 100)
	s := NewSuppressor(80, segsOf(data, 10, 20, 30, 20))
	pass, err := s.Write(data[:5])
	require.NoError(t, err)
	require.Empty(t, pass)
	pass, err = s.Write(data[5:70]) // crosses the ends at 10, 30 and 60
	require.NoError(t, err)
	require.Empty(t, pass)
	require.EqualValues(t, 70, s.Suppressed())
	pass, err = s.Write(data[70:])
	require.NoError(t, err)
	require.Equal(t, data[80:], pass)
	require.True(t, s.Done())

	data[65] ^= 0xff // the bad segment is reported even inside a spanning write
	s = NewSuppressor(80, segsOf(data, 10, 20, 30, 20))
	data[65] ^= 0xff
	_, err = s.Write(data)
	require.ErrorIs(t, err, ErrNonDeterministic)
	require.ErrorContains(t, err, "[60,80)")
}

func TestSuppressReleasedAtWriteBoundary(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	data := randBytes(rng, 60)
	s := NewSuppressor(40, segsOf(data, 25, 15))
	pass, err := s.Write(data[:40])
	require.NoError(t, err)
	require.Empty(t, pass)
	require.True(t, s.Done())
	pass, err = s.Write(data[40:])
	require.NoError(t, err)
	require.Equal(t, data[40:], pass)
	require.Same(t, &data[40], &pass[0]) // a suffix of the input, not a copy
}

func TestSuppressMalformedSegs(t *testing.T) {
	for name, tc := range map[string]struct {
		released uint64
		segs     []wire.SegmentRef
	}{
		"gap":          {30, []wire.SegmentRef{{Start: 0, Len: 10}, {Start: 15, Len: 15}}},
		"not from 0":   {10, []wire.SegmentRef{{Start: 5, Len: 10}}},
		"sum too low":  {30, []wire.SegmentRef{{Start: 0, Len: 10}, {Start: 10, Len: 10}}},
		"sum too high": {15, []wire.SegmentRef{{Start: 0, Len: 10}, {Start: 10, Len: 10}}},
		"empty seg":    {10, []wire.SegmentRef{{Start: 0, Len: 0}, {Start: 0, Len: 10}}},
		"none":         {10, nil},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewSuppressor(tc.released, tc.segs)
			require.ErrorIs(t, s.Err(), ErrBadRecoveryState)
			_, err := s.Write([]byte("x"))
			require.ErrorIs(t, err, ErrBadRecoveryState)
			require.ErrorContains(t, err, "segments")
			require.Error(t, s.Close())
			require.False(t, s.Done())
		})
	}
}

func TestSuppressRandomised(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		data := randBytes(rng, rng.Intn(400))
		released := rng.Intn(len(data) + 1)
		var lens []uint64
		for left := released; left > 0; {
			n := 1 + rng.Intn(min(50, left))
			lens = append(lens, uint64(n))
			left -= n
		}
		s := NewSuppressor(uint64(released), segsOf(data, lens...))
		var out []byte
		for rest := data; len(rest) > 0; {
			n := 1 + rng.Intn(min(60, len(rest)))
			pass, err := s.Write(rest[:n])
			require.NoError(t, err, "seed %d", seed)
			out = append(out, pass...)
			rest = rest[n:]
		}
		require.Equal(t, data[released:], append([]byte{}, out...), "seed %d", seed)
		require.True(t, s.Done(), "seed %d", seed)
		require.NoError(t, s.Close(), "seed %d", seed)
	}
}
