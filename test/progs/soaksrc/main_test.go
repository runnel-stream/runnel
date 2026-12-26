package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/progs/soak"
)

// ckpt is one checkpoint control line as the shim parses it.
type ckpt struct {
	out   uint64 // stdout bytes of this process
	state state
	raw   int // length of the state's JSON
}

func parseCkpts(t *testing.T, ctl []byte) []ckpt {
	t.Helper()
	var out []ckpt
	sc := bufio.NewScanner(bytes.NewReader(ctl))
	for sc.Scan() {
		c, ok, err := shim.ParseLine(sc.Bytes())
		require.NoError(t, err)
		require.True(t, ok, "a control line: %s", sc.Text())
		require.Equal(t, shim.KindCheckpoint, c.Kind)
		require.Nil(t, c.In, "a source's checkpoint has no input")
		require.NotNil(t, c.Out.Bytes)
		var st state
		require.NoError(t, json.Unmarshal(c.State, &st))
		out = append(out, ckpt{out: *c.Out.Bytes, state: st, raw: len(c.State)})
	}
	return out
}

func source(seed uint64, line int) soak.Source { return soak.Source{Seed: seed, Line: line} }

// Written from 0: exactly the stream's first n bytes, with a checkpoint
// after every ckpt-bytes whose state is the offset its out count reaches.
func TestRunFromZero(t *testing.T) {
	const n = 5<<20 + 77
	var out, ctl bytes.Buffer
	cfg := config{bytes: n, seed: 11, line: 100, ckptBytes: 1 << 20}
	require.NoError(t, run(&out, &ctl, cfg, 0))
	want := make([]byte, n)
	source(11, 100).Fill(want, 0)
	require.Equal(t, want, out.Bytes())
	cks := parseCkpts(t, ctl.Bytes())
	require.Len(t, cks, 5)
	for i, c := range cks {
		require.GreaterOrEqual(t, c.out, uint64(i+1)<<20, "checkpoint %d", i)
		require.Less(t, c.out, uint64(i+2)<<20, "checkpoint %d", i)
		require.Equal(t, c.out, c.state.Offset, "a first process's offset is its out count")
		require.Less(t, c.raw, stream.MaxStateBytes)
	}
}

// A process killed anywhere and started again from any of its checkpoints
// continues where the checkpoint says: what the earlier one wrote up to
// the checkpoint, followed by what the later one writes, is the stream of
// an undisturbed run (the coordinator truncates what was written beyond
// the checkpoint). Its checkpoints count its own bytes and state the
// absolute offset.
func TestResumeFromCheckpoint(t *testing.T) {
	const n = 3 << 20
	cfg := config{bytes: n, seed: 12, line: soak.DefaultLine, ckptBytes: 256 << 10}
	want := make([]byte, n)
	source(12, soak.DefaultLine).Fill(want, 0)
	rng := rand.New(rand.NewPCG(3, 4))
	var stream []byte
	var from uint64
	for attempt := 0; from < n; attempt++ {
		var out, ctl bytes.Buffer
		require.NoError(t, run(&out, &ctl, cfg, from))
		cks := parseCkpts(t, ctl.Bytes())
		for _, c := range cks {
			require.Equal(t, from+c.out, c.state.Offset)
		}
		if attempt > 4 || len(cks) == 0 {
			stream = append(stream, out.Bytes()...)
			break
		}
		// Killed somewhere after a random checkpoint: what it wrote beyond
		// the checkpoint is truncated, and the next attempt starts there.
		c := cks[rng.IntN(len(cks))]
		stream = append(stream, out.Bytes()[:c.out]...)
		from = c.state.Offset
	}
	require.Equal(t, want, stream)
}

// -rate paces the writes, and a stall of the reader is not made up for
// afterwards: the bytes after it come at the rate, not in a burst.
func TestRateWithoutCatchUp(t *testing.T) {
	const n = 400 << 10
	cfg := config{bytes: n, seed: 1, line: 64, ckptBytes: 1 << 20, rate: 1 << 20}
	began := time.Now()
	require.NoError(t, run(&bytes.Buffer{}, &bytes.Buffer{}, cfg, 0))
	paced := time.Since(began)
	// 400 KiB at 1 MiB/s is due after about 0.39 s.
	require.GreaterOrEqual(t, paced, 350*time.Millisecond)
	require.Less(t, paced, 2*time.Second)

	stall := &stallWriter{at: 100 << 10, d: 500 * time.Millisecond}
	began = time.Now()
	require.NoError(t, run(stall, &bytes.Buffer{}, cfg, 0))
	took := time.Since(began)
	// The stall adds itself: 0.39 s + 0.5 s, not 0.5 s (a catch-up would
	// write the 300 KiB after the stall at once).
	require.GreaterOrEqual(t, took, 800*time.Millisecond)
	require.Equal(t, n, stall.n)
}

// -bytes 0 writes the stream without end, until stdout fails.
func TestEndless(t *testing.T) {
	w := &failWriter{left: 2<<20 + 5}
	err := run(w, &bytes.Buffer{}, config{seed: 13, line: soak.DefaultLine, ckptBytes: 1 << 20}, 0)
	require.ErrorIs(t, err, errFull)
	want := make([]byte, w.buf.Len())
	source(13, soak.DefaultLine).Fill(want, 0)
	require.Equal(t, want, w.buf.Bytes())
	require.GreaterOrEqual(t, w.buf.Len(), 2<<20-64<<10)
}

var errFull = errors.New("full")

// failWriter takes left bytes, then fails.
type failWriter struct {
	buf  bytes.Buffer
	left int
}

func (w *failWriter) Write(p []byte) (int, error) {
	if len(p) > w.left {
		return 0, errFull
	}
	w.left -= len(p)
	return w.buf.Write(p)
}

// stallWriter sleeps d once, on the first write past at bytes.
type stallWriter struct {
	at, n   int
	d       time.Duration
	stalled bool
}

func (w *stallWriter) Write(p []byte) (int, error) {
	if !w.stalled && w.n >= w.at {
		w.stalled = true
		time.Sleep(w.d)
	}
	w.n += len(p)
	return len(p), nil
}
