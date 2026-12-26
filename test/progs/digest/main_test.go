package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/progs/soak"
)

type ckpt struct {
	in    uint64 // input bytes of this process
	state []byte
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
		require.NotNil(t, c.In.Bytes)
		require.NotNil(t, c.Out.Bytes)
		require.Zero(t, *c.Out.Bytes, "nothing is written before the end")
		require.Less(t, len(c.State), stream.MaxStateBytes)
		out = append(out, ckpt{in: *c.In.Bytes, state: c.State})
	}
	return out
}

func input(n int) []byte {
	b := make([]byte, n)
	soak.Source{Seed: 21, Line: soak.DefaultLine}.Fill(b, 0)
	return b
}

func want(b []byte) string {
	sum := sha256.Sum256(b)
	return soak.Result(hex.EncodeToString(sum[:]), uint64(len(b)))
}

// At the end of its input it writes the SHA-256 and length of all of it,
// and checkpoints every ckpt-bytes before.
func TestDigestWhole(t *testing.T) {
	in := input(5<<20 + 3)
	var out, ctl bytes.Buffer
	require.NoError(t, run(bytes.NewReader(in), &out, &ctl, 1<<20, nil))
	require.Equal(t, want(in), out.String())
	cks := parseCkpts(t, ctl.Bytes())
	require.Len(t, cks, 5)
	for i, c := range cks {
		require.GreaterOrEqual(t, c.in, uint64(i+1)<<20)
	}
}

// Killed anywhere and started again from any of its checkpoints, on the
// input from the checkpoint's offset (as the coordinator delivers it), it
// writes the digest of the whole input.
func TestDigestResumed(t *testing.T) {
	in := input(4 << 20)
	rng := rand.New(rand.NewPCG(5, 6))
	var resumed []byte // the state of the checkpoint resumed from
	var from uint64
	for attempt := 0; ; attempt++ {
		var out, ctl bytes.Buffer
		require.NoError(t, run(bytes.NewReader(in[from:]), &out, &ctl, 256<<10, resumed))
		cks := parseCkpts(t, ctl.Bytes())
		if attempt == 5 || len(cks) == 0 {
			require.Equal(t, want(in), out.String())
			return
		}
		c := cks[rng.IntN(len(cks))]
		var st state
		require.NoError(t, json.Unmarshal(c.state, &st))
		require.Equal(t, from+c.in, st.Bytes, "the state counts the whole input")
		resumed, from = c.state, st.Bytes
	}
}

// A state that is not one is refused.
func TestBadState(t *testing.T) {
	require.Error(t, run(bytes.NewReader(nil), &bytes.Buffer{}, &bytes.Buffer{}, 1, []byte(`{"bytes":3,"sha256":"AAAA"}`)))
}
