package shim

import (
	"bytes"
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// splitResult is what feeding one batch produced.
type splitResult struct {
	out      []byte
	done     bool // done was reported by Write (not merely after Close)
	closed   bool // the input ran out before done and Close was called
	consumed uint64
}

// splitFeed feeds input[From():] to a fresh splitter of [start, end) in the
// chunk sizes next() returns (0 means an empty Write) until done, or until the
// input runs out, then Close. It checks that every out aliases its p.
func splitFeed(t *testing.T, input []byte, start, end uint64, next func() int) splitResult {
	t.Helper()
	s := NewSplitter(start, end)
	var r splitResult
	pos := s.From()
	require.LessOrEqual(t, pos, uint64(len(input)))
	for pos < uint64(len(input)) {
		n := next()
		if rem := uint64(len(input)) - pos; uint64(n) > rem {
			n = int(rem)
		}
		p := input[pos : pos+uint64(n)]
		out, done := s.Write(p)
		splitRequireAlias(t, p, out)
		r.out = append(r.out, out...)
		pos += uint64(n)
		if done {
			r.done = true
			break
		}
	}
	if !r.done {
		r.closed = true
		out := s.Close()
		r.out = append(r.out, out...)
		// After Close the splitter is done.
		out2, done := s.Write([]byte("x\n"))
		require.Empty(t, out2)
		require.True(t, done)
	}
	r.consumed = s.Consumed()
	return r
}

// splitRequireAlias checks that out is a sub-slice of p (no copy).
func splitRequireAlias(t *testing.T, p, out []byte) {
	t.Helper()
	if len(out) == 0 {
		return
	}
	require.NotEmpty(t, p)
	o := &out[0]
	off := -1
	for i := range p {
		if &p[i] == o {
			off = i
			break
		}
	}
	require.GreaterOrEqual(t, off, 0, "out does not alias p")
	require.LessOrEqual(t, off+len(out), len(p))
}

// splitOracle returns the bytes of the records of input that begin in
// [start, end), each up to and including its LF (or the end of input).
func splitOracle(input []byte, start, end uint64) []byte {
	var out []byte
	begin := uint64(0)
	for begin < uint64(len(input)) {
		stop := uint64(len(input))
		if i := bytes.IndexByte(input[begin:], '\n'); i >= 0 {
			stop = begin + uint64(i) + 1
		}
		if begin >= start && begin < end {
			out = append(out, input[begin:stop]...)
		}
		begin = stop
	}
	return out
}

func splitWhole() int { return 1 << 30 }
func splitOne() int   { return 1 }

// splitWithEmpties writes one byte at a time with an empty Write before each.
func splitWithEmpties() func() int {
	n := 0
	return func() int {
		n++
		if n%2 == 1 {
			return 0
		}
		return 1
	}
}

func TestSplitterCases(t *testing.T) {
	cases := []struct {
		name         string
		input        string
		start, end   uint64
		want         string
		wantConsumed uint64
		wantClosed   bool
	}{
		// LF exactly at end-1: the record ending there is ours; the next one
		// begins at end and belongs to the next batch, even when its bytes
		// come in the same Write.
		{"lf at end-1, first", "ab\ncd\n", 0, 3, "ab\n", 3, false},
		{"lf at end-1, next", "ab\ncd\n", 3, 6, "cd\n", 6, false},
		// LF at end: the record is delivered whole, one byte past end.
		{"lf at end, first", "abc\nde\n", 0, 3, "abc\n", 4, false},
		{"lf at end, next", "abc\nde\n", 3, 7, "de\n", 7, false},
		// A record spanning three batches.
		{"span, first", "abcdefghi\nz\n", 0, 3, "abcdefghi\n", 10, false},
		{"span, middle", "abcdefghi\nz\n", 3, 6, "", 6, false},
		{"span, last", "abcdefghi\nz\n", 6, 9, "", 9, false},
		{"span, after", "abcdefghi\nz\n", 9, 12, "z\n", 12, false},
		// No record begins in the batch.
		{"no record", "a\nbcdef\n", 3, 5, "", 5, false},
		// start == 0.
		{"start 0", "x\ny\n", 0, 1, "x\n", 2, false},
		{"start 0, several records", "x\ny\nz\n", 0, 5, "x\ny\nz\n", 6, false},
		{"start 0, record at end excluded", "x\ny\nz\n", 0, 4, "x\ny\n", 4, false},
		// start > 0: the byte at start-1 is an LF, or is not.
		{"byte before is lf", "ab\ncd\n", 3, 4, "cd\n", 6, false},
		{"byte before is not lf", "ab\ncd\nef\n", 4, 7, "ef\n", 9, false},
		// Input without a final LF: the last record is delivered as it is.
		{"no final lf, own record", "ab\ncd", 3, 5, "cd", 5, true},
		{"no final lf, whole input", "abcd", 0, 2, "abcd", 4, true},
		{"no final lf, no record", "abcd", 2, 4, "", 4, false},
		{"no final lf, record starts late", "ab\ncd", 1, 5, "cd", 5, true},
		// A CR before an LF is an ordinary byte.
		{"crlf, first", "a\r\nb\r\n", 0, 2, "a\r\n", 3, false},
		{"crlf, second", "a\r\nb\r\n", 2, 6, "b\r\n", 6, false},
		// Empty input: Close at once.
		{"empty input", "", 0, 1, "", 0, true},
		// A batch of one byte.
		{"one byte, first", "a\nb\n", 0, 1, "a\n", 2, false},
		{"one byte, lf", "a\nb\n", 1, 2, "", 2, false},
		{"one byte, record start", "a\nb\n", 2, 3, "b\n", 4, false},
		{"one byte, lf only", "a\nb\n", 3, 4, "", 4, false},
		// Empty records (consecutive LFs) are records.
		{"empty records", "\n\n\n", 1, 3, "\n\n", 3, false},
	}
	feeds := []struct {
		name string
		next func() func() int
	}{
		{"whole", func() func() int { return splitWhole }},
		{"one byte", func() func() int { return splitOne }},
		{"with empties", splitWithEmpties},
	}
	for _, c := range cases {
		for _, f := range feeds {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				r := splitFeed(t, []byte(c.input), c.start, c.end, f.next())
				require.Equal(t, c.want, string(r.out))
				require.Equal(t, c.wantConsumed, r.consumed)
				require.Equal(t, c.wantClosed, r.closed)
				require.Equal(t, string(splitOracle([]byte(c.input), c.start, c.end)), c.want, "case disagrees with oracle")
			})
		}
	}
}

// TestSplitterDoneEarliest pins when done is reported: at the LF that ends the
// last record beginning before end, or at the byte end-1 when no record begins
// in the batch; never earlier.
func TestSplitterDoneEarliest(t *testing.T) {
	cases := []struct {
		name       string
		input      string
		start, end uint64
		doneAt     uint64 // offset of the byte whose Write reports done
	}{
		{"middle of a long record", "abcdefghi\nz\n", 3, 6, 5},
		{"lf at end-1, no record", "ab\ncd\n", 1, 3, 2},
		{"record past end", "abc\nde\n", 0, 3, 3},
		{"lf at end-1, own record", "ab\ncd\n", 0, 3, 2},
		{"record begins at start", "ab\ncd\nef\n", 3, 4, 5},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := []byte(c.input)
			s := NewSplitter(c.start, c.end)
			for o := s.From(); o < uint64(len(in)); o++ {
				_, done := s.Write(in[o : o+1])
				require.Equal(t, o == c.doneAt, done, "offset %d", o)
				if done {
					require.Equal(t, c.doneAt+1, s.Consumed())
					return
				}
			}
			t.Fatal("never done")
		})
	}
}

func TestSplitterDoneStopsFeeding(t *testing.T) {
	s := NewSplitter(0, 2)
	out, done := s.Write([]byte("ab\ncd\n"))
	require.Equal(t, "ab\n", string(out))
	require.True(t, done)
	require.EqualValues(t, 3, s.Consumed())

	out, done = s.Write([]byte("more\n"))
	require.Empty(t, out)
	require.True(t, done)
	out, done = s.Write(nil)
	require.Empty(t, out)
	require.True(t, done)
	require.Empty(t, s.Close())
	require.EqualValues(t, 3, s.Consumed(), "bytes after done are not counted")
}

func TestSplitterFrom(t *testing.T) {
	require.EqualValues(t, 0, NewSplitter(0, 5).From())
	require.EqualValues(t, 0, NewSplitter(1, 5).From())
	require.EqualValues(t, 9, NewSplitter(10, 20).From())
}

func TestSplitterWriteNoAlloc(t *testing.T) {
	buf := bytes.Repeat([]byte("abcdefg\n"), 64)
	noLF := bytes.Repeat([]byte("abcdefgh"), 64)
	// One splitter that keeps seeking, one that keeps delivering.
	seek := NewSplitter(1, 1<<62)
	deliver := NewSplitter(0, 1<<62)
	allocs := testing.AllocsPerRun(100, func() {
		for i := 0; i < len(buf); i += 32 {
			seek.Write(noLF[i : i+32])
			deliver.Write(buf[i : i+32])
		}
	})
	require.Zero(t, allocs)
}

func TestSplitterProperty(t *testing.T) {
	seeds := []int64{1}
	random := time.Now().UnixNano()
	if v := os.Getenv("RUNNEL_SPLIT_SEED"); v != "" {
		var err error
		random, err = strconv.ParseInt(v, 10, 64)
		require.NoError(t, err)
	}
	seeds = append(seeds, random)
	t.Logf("random seed %d (replay with RUNNEL_SPLIT_SEED=%d)", random, random)
	for _, seed := range seeds {
		splitProperty(t, seed)
	}
}

func splitProperty(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	densities := []float64{0, 0.005, 0.05, 0.2, 0.5, 1}
	for iter := 0; iter < 2000; iter++ {
		// Input: random length up to 4 KiB, random LF density.
		var n int
		switch rng.Intn(3) {
		case 0:
			n = 1 + rng.Intn(16)
		case 1:
			n = 1 + rng.Intn(256)
		default:
			n = 1 + rng.Intn(4096)
		}
		density := densities[rng.Intn(len(densities))]
		input := make([]byte, n)
		for i := range input {
			if rng.Float64() < density {
				input[i] = '\n'
			} else {
				input[i] = byte('a' + rng.Intn(3))
				if rng.Intn(20) == 0 {
					input[i] = '\r'
				}
			}
		}
		if rng.Intn(2) == 0 {
			input[n-1] = '\n'
		}

		// A random chain of cuts covering [0, n).
		maxBatch := 1 + rng.Intn(n)
		var cuts []uint64
		for c := uint64(0); c < uint64(n); {
			cuts = append(cuts, c)
			c += uint64(1 + rng.Intn(maxBatch))
		}
		cuts = append(cuts, uint64(n))

		maxChunk := 1 + rng.Intn(64)
		next := func() int {
			if rng.Intn(10) == 0 {
				return 0
			}
			return 1 + rng.Intn(maxChunk)
		}

		var all []byte
		for i := 0; i+1 < len(cuts); i++ {
			start, end := cuts[i], cuts[i+1]
			r := splitFeed(t, input, start, end, next)
			want := splitOracle(input, start, end)
			if !bytes.Equal(want, r.out) {
				t.Fatalf("seed %d iter %d batch [%d,%d): got %q want %q (input %q)", seed, iter, start, end, r.out, want, input)
			}
			if r.closed {
				// The input ended before done: everything was consumed.
				require.Equal(t, uint64(n), r.consumed, "seed %d iter %d", seed, iter)
			} else if r.consumed < end {
				t.Fatalf("seed %d iter %d batch [%d,%d): consumed %d < end", seed, iter, start, end, r.consumed)
			}
			all = append(all, r.out...)
		}
		if !bytes.Equal(input, all) {
			t.Fatalf("seed %d iter %d: concatenation differs from input %q, got %q (cuts %v)", seed, iter, input, all, cuts)
		}
	}
}
