// Command digest is the soak run's sink, for tests: a checkpointing node
// with one output that reads its input, keeps its SHA-256 and, at the end of
// the input, writes one line "<hex sha-256> <bytes>" (soak.Result).
//
//	digest [-ckpt-bytes 16Mi]
//
// After every -ckpt-bytes of input it checkpoints with its own input bytes
// as in, out 0 (nothing is written before the end) and the hash's state as
// state ({"bytes": <input offset reached>, "sha256": <the hash's marshalled
// state>}), so that a restart from a checkpoint, given the input from that
// offset, still writes the digest of the whole input.
package main

import (
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash"
	"io"
	"os"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/test/progs/soak"
)

// state is the checkpoint state: the input offset reached and the hash's
// state there (about a hundred bytes).
type state struct {
	Bytes  uint64 `json:"bytes"`
	SHA256 []byte `json:"sha256"`
}

func main() {
	ckpt := soak.Quantity(16 << 20)
	flag.Var(&ckpt, "ckpt-bytes", "input bytes between checkpoints")
	flag.Parse()
	if ckpt == 0 {
		fmt.Fprintln(os.Stderr, "digest: -ckpt-bytes must be positive")
		os.Exit(2)
	}
	data, err := os.ReadFile(os.Getenv(shim.EnvStateFile))
	if errors.Is(err, os.ErrNotExist) {
		data, err = nil, nil
	}
	if err == nil {
		err = run(os.Stdin, os.Stdout, os.Stderr, uint64(ckpt), data)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "digest:", err)
		os.Exit(1)
	}
}

// run digests in, continuing from the checkpoint state resumed (nil: from
// the start), checkpointing to ctl, and writes the result line to out.
func run(in io.Reader, out, ctl io.Writer, ckptBytes uint64, resumed []byte) error {
	h := sha256.New()
	var total uint64
	if resumed != nil {
		var st state
		if err := json.Unmarshal(resumed, &st); err != nil {
			return fmt.Errorf("state: %w", err)
		}
		if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(st.SHA256); err != nil {
			return fmt.Errorf("state: %w", err)
		}
		total = st.Bytes
	}
	buf := make([]byte, 64<<10)
	var read, since uint64 // by this process
	for {
		n, err := in.Read(buf)
		h.Write(buf[:n])
		read += uint64(n)
		since += uint64(n)
		if since >= ckptBytes {
			since = 0
			if err := checkpoint(ctl, h, read, total+read); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	_, err := io.WriteString(out, soak.Result(hex.EncodeToString(h.Sum(nil)), total+read))
	return err
}

// checkpoint writes a checkpoint control line: in is this process's input
// bytes, offset the input offset they reach, and h's state there.
func checkpoint(ctl io.Writer, h hash.Hash, in, offset uint64) error {
	sum, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return err
	}
	b, err := json.Marshal(map[string]any{
		names.ControlKey: shim.KindCheckpoint,
		"in":             map[string]uint64{"bytes": in},
		"out":            map[string]uint64{"bytes": 0},
		"state":          state{Bytes: offset, SHA256: sum},
	})
	if err != nil {
		return err
	}
	_, err = ctl.Write(append(b, '\n'))
	return err
}
