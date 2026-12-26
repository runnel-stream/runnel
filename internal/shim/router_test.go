package shim

import (
	"bytes"
	"errors"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type sink map[string]*bytes.Buffer

func (s sink) emit(port string, p []byte) error {
	b, ok := s[port]
	if !ok {
		b = &bytes.Buffer{}
		s[port] = b
	}
	b.Write(p) // copies: p is only valid until emit returns
	return nil
}

func (s sink) get(port string) string {
	if b, ok := s[port]; ok {
		return b.String()
	}
	return ""
}

func nBytes(n uint64) Count { return Count{Bytes: &n} }
func nLines(n uint64) Count { return Count{Lines: &n} }

func newSinkRouter(ports ...string) (*Router, sink) {
	s := sink{}
	return NewRouter(ports, s.emit), s
}

func TestSinglePortPassesThrough(t *testing.T) {
	r, s := newSinkRouter("output")
	require.NoError(t, r.Stdout([]byte("abc")))
	require.Equal(t, "abc", s.get("output")) // emitted immediately
	require.NoError(t, r.Stdout([]byte("\ndef")))
	require.NoError(t, r.Claim("output", nLines(5))) // accepted and ignored
	require.NoError(t, r.CloseStdout())
	require.Equal(t, "abc\ndef", s.get("output"))
	require.EqualValues(t, 7, r.PortOffset("output"))
}

func TestSinglePortUnknownClaim(t *testing.T) {
	r, _ := newSinkRouter("output")
	require.ErrorIs(t, r.Claim("other", nBytes(1)), ErrUnknownPort)
}

func TestSinglePortOffsetsAt(t *testing.T) {
	r, _ := newSinkRouter("output")
	require.NoError(t, r.Stdout([]byte("abc")))
	require.NoError(t, r.Stdout([]byte("defg")))
	offs, ok := r.OffsetsAt(5)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"output": 5}, offs)
	offs, ok = r.OffsetsAt(7)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"output": 7}, offs)
	_, ok = r.OffsetsAt(8)
	require.False(t, ok)
}

func TestClaimLines(t *testing.T) {
	r, s := newSinkRouter("eu", "error")
	require.NoError(t, r.Stdout([]byte("a\nb\nc\n")))
	require.Empty(t, s.get("eu")) // held until claimed
	require.NoError(t, r.Claim("eu", nLines(2)))
	require.NoError(t, r.Claim("error", nLines(1)))
	require.Equal(t, "a\nb\n", s.get("eu"))
	require.Equal(t, "c\n", s.get("error"))
	require.NoError(t, r.CloseStdout())
}

func TestClaimBeforeStdout(t *testing.T) {
	r, s := newSinkRouter("eu", "error")
	require.NoError(t, r.Claim("eu", nBytes(4)))
	require.NoError(t, r.Stdout([]byte("abcdef")))
	require.Equal(t, "abcd", s.get("eu"))
	require.EqualValues(t, 4, r.PortOffset("eu"))
	_, ok := r.OffsetsAt(6) // "ef" unclaimed
	require.False(t, ok)
	offs, ok := r.OffsetsAt(4)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 4, "error": 0}, offs)
}

func TestClaimBytesProgressive(t *testing.T) {
	r, s := newSinkRouter("eu", "error")
	require.NoError(t, r.Claim("eu", nBytes(5)))
	require.NoError(t, r.Claim("error", nBytes(1)))
	require.NoError(t, r.Stdout([]byte("ab")))
	require.Equal(t, "ab", s.get("eu"))
	require.NoError(t, r.Stdout([]byte("cdefg")))
	require.Equal(t, "abcde", s.get("eu"))
	require.Equal(t, "f", s.get("error"))
}

func TestClaimLinesWaitsForWholeClaim(t *testing.T) {
	r, s := newSinkRouter("eu", "error")
	require.NoError(t, r.Claim("eu", nLines(2)))
	require.NoError(t, r.Claim("error", nBytes(1)))
	require.NoError(t, r.Stdout([]byte("a\nb")))
	require.Empty(t, s.get("eu"))
	require.NoError(t, r.Stdout([]byte("\nz")))
	require.Equal(t, "a\nb\n", s.get("eu"))
	require.Equal(t, "z", s.get("error"))
}

func TestClaimBytesAndLinesMixed(t *testing.T) {
	r, s := newSinkRouter("eu", "us", "error")
	require.NoError(t, r.Claim("eu", nBytes(3)))
	require.NoError(t, r.Stdout([]byte("x\nyline1\nli")))
	require.NoError(t, r.Claim("us", nLines(2)))
	require.NoError(t, r.Claim("error", nBytes(2)))
	require.NoError(t, r.Claim("eu", nLines(1)))
	require.NoError(t, r.Stdout([]byte("ne2\nQQtail\n")))
	require.Equal(t, "x\nytail\n", s.get("eu"))
	require.Equal(t, "line1\nline2\n", s.get("us"))
	require.Equal(t, "QQ", s.get("error"))
	require.NoError(t, r.CloseStdout())
	offs, ok := r.OffsetsAt(9)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 3, "us": 6, "error": 0}, offs)
}

func TestUnknownPort(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	require.ErrorIs(t, r.Claim("nope", nBytes(1)), ErrUnknownPort)
}

func TestBadCount(t *testing.T) {
	one, zero := uint64(1), uint64(0)
	for name, c := range map[string]Count{
		"zero bytes": {Bytes: &zero},
		"zero lines": {Lines: &zero},
		"neither":    {},
		"both":       {Bytes: &one, Lines: &one},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := newSinkRouter("eu", "error")
			require.ErrorIs(t, r.Claim("eu", c), ErrBadControl)
		})
	}
}

func TestUnclaimedOverflow(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	require.NoError(t, r.Stdout(make([]byte, MaxUnclaimed)))
	require.ErrorIs(t, r.Stdout([]byte{1}), ErrUnclaimedOverflow)
	require.ErrorIs(t, r.Claim("eu", nBytes(1)), ErrUnclaimedOverflow) // sticky
}

func TestUnclaimedLimitCountsAfterResolve(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	r.maxUnclaimed = 4
	require.NoError(t, r.Claim("eu", nBytes(6)))
	require.NoError(t, r.Stdout([]byte("abcdefghij"))) // 4 left unclaimed
	require.ErrorIs(t, r.Stdout([]byte("k")), ErrUnclaimedOverflow)
}

func TestClaimOverflow(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	r.maxPendingClaims = 3
	for range 3 {
		require.NoError(t, r.Claim("eu", nBytes(1)))
	}
	require.ErrorIs(t, r.Claim("eu", nBytes(1)), ErrClaimOverflow)
}

func TestClaimQueueDrainsBelowBound(t *testing.T) {
	r, s := newSinkRouter("eu", "error")
	r.maxPendingClaims = 2
	for range 10 {
		require.NoError(t, r.Claim("eu", nBytes(1)))
		require.NoError(t, r.Claim("error", nBytes(1)))
		require.NoError(t, r.Stdout([]byte("xy")))
	}
	require.Equal(t, strings.Repeat("x", 10), s.get("eu"))
}

func TestCloseResolvesTailLine(t *testing.T) {
	r, s := newSinkRouter("eu", "error")
	require.NoError(t, r.Stdout([]byte("x\ny")))
	require.NoError(t, r.Claim("eu", nLines(2)))
	require.Empty(t, s.get("eu"))
	require.NoError(t, r.CloseStdout())
	require.Equal(t, "x\ny", s.get("eu"))
}

func TestCloseWithLeftover(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	require.NoError(t, r.Stdout([]byte("a\nb\n")))
	require.NoError(t, r.Claim("eu", nLines(1)))
	require.ErrorIs(t, r.CloseStdout(), ErrUnclaimedOverflow)
}

func TestCloseUnsatisfiableLines(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	require.NoError(t, r.Stdout([]byte("a\nb")))
	require.NoError(t, r.Claim("eu", nLines(3)))
	require.ErrorIs(t, r.CloseStdout(), ErrClaimUnsatisfied)
}

func TestCloseUnsatisfiableBytes(t *testing.T) {
	r, s := newSinkRouter("eu", "error")
	require.NoError(t, r.Stdout([]byte("abc")))
	require.NoError(t, r.Claim("eu", nBytes(5)))
	require.Equal(t, "abc", s.get("eu"))
	require.ErrorIs(t, r.CloseStdout(), ErrClaimUnsatisfied)
}

func TestCallsAfterClose(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	require.NoError(t, r.CloseStdout())
	require.NoError(t, r.CloseStdout()) // idempotent
	require.ErrorIs(t, r.Stdout([]byte("a")), errStdoutClosed)
	require.ErrorIs(t, r.Claim("eu", nBytes(1)), errStdoutClosed)
}

func TestEmitErrorPropagatesAndSticks(t *testing.T) {
	boom := errors.New("boom")
	calls := 0
	r := NewRouter([]string{"eu", "error"}, func(string, []byte) error {
		calls++
		return boom
	})
	require.NoError(t, r.Stdout([]byte("abc")))
	require.ErrorIs(t, r.Claim("eu", nBytes(2)), boom)
	require.Equal(t, 1, calls)
	require.ErrorIs(t, r.Stdout([]byte("d")), boom)
	require.ErrorIs(t, r.Claim("error", nBytes(1)), boom)
	require.ErrorIs(t, r.CloseStdout(), boom)
	require.Equal(t, 1, calls)

	single := NewRouter([]string{"out"}, func(string, []byte) error { return boom })
	require.ErrorIs(t, single.Stdout([]byte("x")), boom)
	require.ErrorIs(t, single.CloseStdout(), boom)
}

func TestOffsetsAt(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	require.NoError(t, r.Stdout([]byte("a\nb\nc\n")))
	require.NoError(t, r.Claim("eu", nLines(2)))
	require.NoError(t, r.Claim("error", nLines(1)))
	offs, ok := r.OffsetsAt(6)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 4, "error": 2}, offs)
	offs, ok = r.OffsetsAt(4)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 4, "error": 0}, offs)
	offs, ok = r.OffsetsAt(1)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 1, "error": 0}, offs)
	offs, ok = r.OffsetsAt(0)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 0, "error": 0}, offs)
	_, ok = r.OffsetsAt(9)
	require.False(t, ok)
}

// alternate claims one byte at a time between two ports, creating one history
// run per byte.
func alternate(t *testing.T, r *Router, n int) {
	for i := range n {
		port := "eu"
		if i%2 == 1 {
			port = "error"
		}
		require.NoError(t, r.Claim(port, nBytes(1)))
		require.NoError(t, r.Stdout([]byte{'x'}))
	}
}

func TestHistoryMergesAdjacentRuns(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	r.hist.max = 2
	for range 100 {
		require.NoError(t, r.Claim("eu", nBytes(1)))
		require.NoError(t, r.Stdout([]byte{'x'}))
	}
	require.NoError(t, r.Claim("error", nBytes(1)))
	require.NoError(t, r.Stdout([]byte{'y'}))
	offs, ok := r.OffsetsAt(1) // a single merged run keeps everything answerable
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 1, "error": 0}, offs)
}

func TestHistoryBound(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	r.hist.max = 4
	alternate(t, r, 10) // runs [0,1) .. [9,10); only [6,10) retained
	_, ok := r.OffsetsAt(5)
	require.False(t, ok)
	for off := uint64(6); off <= 10; off++ {
		offs, ok := r.OffsetsAt(off)
		require.True(t, ok, "off %d", off)
		require.Equal(t, map[string]uint64{"eu": (off + 1) / 2, "error": off / 2}, offs)
	}
}

func TestForgetBelow(t *testing.T) {
	r, _ := newSinkRouter("eu", "error")
	alternate(t, r, 10)
	r.ForgetBelow(7)
	_, ok := r.OffsetsAt(6)
	require.False(t, ok)
	for off := uint64(7); off <= 10; off++ {
		offs, ok := r.OffsetsAt(off)
		require.True(t, ok, "off %d", off)
		require.Equal(t, map[string]uint64{"eu": (off + 1) / 2, "error": off / 2}, offs)
	}
	r.ForgetBelow(100) // clamps to all claimed so far
	offs, ok := r.OffsetsAt(10)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 5, "error": 5}, offs)
	alternate(t, r, 2)
	offs, ok = r.OffsetsAt(11)
	require.True(t, ok)
	require.Equal(t, map[string]uint64{"eu": 6, "error": 5}, offs)
}

// record is one claim together with the stdout it covers.
type record struct {
	port  string
	lines bool
	n     uint64
	data  string
}

// genRecords builds a random stdout partitioned into claims. Only the final
// record may be an unterminated tail line.
func genRecords(rng *rand.Rand, ports []string) []record {
	alphabet := "ab\n"
	recs := make([]record, 1+rng.Intn(30))
	for i := range recs {
		rec := record{port: ports[rng.Intn(len(ports))], lines: rng.Intn(2) == 0, n: 1 + uint64(rng.Intn(5))}
		var b strings.Builder
		if rec.lines {
			for l := range rec.n {
				lineLen := rng.Intn(4)
				for range lineLen {
					b.WriteByte("xyz"[rng.Intn(3)])
				}
				if i == len(recs)-1 && l == rec.n-1 && rng.Intn(2) == 0 {
					if lineLen == 0 {
						b.WriteByte('t') // a tail line needs at least one byte
					}
					break
				}
				b.WriteByte('\n')
			}
		} else {
			for range rec.n {
				b.WriteByte(alphabet[rng.Intn(len(alphabet))])
			}
		}
		rec.data = b.String()
		recs[i] = rec
	}
	return recs
}

// referenceRoute splits stdout by claims the obvious way: one pass over the
// whole stream, with an unterminated tail counting as a final line.
func referenceRoute(stdout string, recs []record) map[string]string {
	out := map[string]string{}
	for _, rec := range recs {
		var take int
		if rec.lines {
			for range rec.n {
				i := strings.IndexByte(stdout[take:], '\n')
				if i < 0 {
					take = len(stdout)
					break
				}
				take += i + 1
			}
		} else {
			take = int(rec.n)
		}
		out[rec.port] += stdout[:take]
		stdout = stdout[take:]
	}
	return out
}

func TestRouterRandomised(t *testing.T) {
	ports := []string{"a", "b", "c"}
	for seed := int64(0); seed < 500; seed++ {
		rng := rand.New(rand.NewSource(seed))
		recs := genRecords(rng, ports)
		var full strings.Builder
		for _, rec := range recs {
			full.WriteString(rec.data)
		}
		stdout := full.String()
		want := referenceRoute(stdout, recs)

		r, s := newSinkRouter(ports...)
		bounded := seed%2 == 1
		if bounded {
			r.hist.max = 1 + rng.Intn(4) // exercise dropping old history
		}
		ci, si := 0, 0
		for ci < len(recs) || si < len(stdout) {
			if si < len(stdout) && (ci == len(recs) || rng.Intn(2) == 0) {
				n := 1 + rng.Intn(min(8, len(stdout)-si))
				require.NoError(t, r.Stdout([]byte(stdout[si:si+n])), "seed %d", seed)
				si += n
			} else {
				rec := recs[ci]
				c := nBytes(rec.n)
				if rec.lines {
					c = nLines(rec.n)
				}
				require.NoError(t, r.Claim(rec.port, c), "seed %d", seed)
				ci++
			}
		}
		require.NoError(t, r.CloseStdout(), "seed %d", seed)
		for _, p := range ports {
			require.Equal(t, want[p], s.get(p), "seed %d port %s", seed, p)
			require.EqualValues(t, len(want[p]), r.PortOffset(p), "seed %d port %s", seed, p)
		}
		// Every record boundary answers with the per-port prefix sums; with
		// bounded history only the retained suffix answers, the last always.
		var off uint64
		expect := map[string]uint64{"a": 0, "b": 0, "c": 0}
		answered := 0
		for i, rec := range recs {
			off += uint64(len(rec.data))
			expect[rec.port] += uint64(len(rec.data))
			got, ok := r.OffsetsAt(off)
			if !ok {
				require.True(t, bounded && answered == 0 && i < len(recs)-1, "seed %d off %d", seed, off)
				continue
			}
			answered++
			require.Equal(t, expect, got, "seed %d off %d", seed, off)
		}
	}
}
