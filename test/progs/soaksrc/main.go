// Command soaksrc is the soak run's source, for tests: a checkpointing
// source of a seeded stream whose bytes are a pure function of (seed,
// offset) (test/progs/soak), so that it can be killed and restarted at any
// point.
//
//	soaksrc -bytes N -seed S [-line 256] [-ckpt-bytes 16Mi] [-rate R]
//
// It writes the stream from the offset in the state file the shim provides
// (0 without one) up to N bytes (-bytes 0 never stops), and after every
// -ckpt-bytes a checkpoint whose out count is its own stdout bytes and whose
// state is {"offset": <the stream offset reached>}. Restarted from a
// checkpoint, it continues exactly there; the coordinator truncates what an
// earlier attempt wrote beyond it, so the stream is that of an undisturbed
// run. Sizes take Kubernetes quantities ("4Gi"). -rate R writes at most R
// bytes per second, and what a stalled reader held up is not made up for
// afterwards: the rate bounds the bytes written in any period.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/test/progs/soak"
)

// state is the checkpoint state.
type state struct {
	Offset uint64 `json:"offset"`
}

type config struct {
	bytes     uint64 // 0: endless
	seed      uint64
	line      int
	ckptBytes uint64
	rate      uint64 // bytes per second; 0: unpaced
}

// chunk is the most written at once.
const chunk = 64 << 10

func main() {
	var cfg config
	var n, ckpt, rate soak.Quantity
	ckpt = 16 << 20
	flag.Var(&n, "bytes", "bytes to write; 0 never stops")
	flag.Uint64Var(&cfg.seed, "seed", 1, "seed of the stream")
	flag.IntVar(&cfg.line, "line", soak.DefaultLine, "line length including the LF (at least 2)")
	flag.Var(&ckpt, "ckpt-bytes", "bytes between checkpoints")
	flag.Var(&rate, "rate", "at most this many bytes per second; 0 for no limit")
	flag.Parse()
	cfg.bytes, cfg.ckptBytes, cfg.rate = uint64(n), uint64(ckpt), uint64(rate)
	if cfg.line < 2 || cfg.ckptBytes == 0 {
		fmt.Fprintln(os.Stderr, "soaksrc: -line must be at least 2 and -ckpt-bytes positive")
		os.Exit(2)
	}
	from, err := resume()
	if err == nil {
		err = run(os.Stdout, os.Stderr, cfg, from)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "soaksrc:", err)
		os.Exit(1)
	}
}

// resume returns the offset recorded in the state file, or 0.
func resume() (uint64, error) {
	data, err := os.ReadFile(os.Getenv(shim.EnvStateFile))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var st state
	if err := json.Unmarshal(data, &st); err != nil {
		return 0, fmt.Errorf("state file: %w", err)
	}
	return st.Offset, nil
}

// run writes the stream from offset from to w, and its checkpoints to ctl.
// Every write to w is complete before a checkpoint covering it is written.
func run(w, ctl io.Writer, cfg config, from uint64) error {
	src := soak.Source{Seed: cfg.seed, Line: cfg.line}
	size := uint64(chunk)
	if cfg.rate > 0 {
		// Several writes a second even at a low rate.
		size = max(1, min(size, cfg.rate/20))
	}
	buf := make([]byte, size)
	var written, sinceCkpt uint64 // by this process
	// due is when the bytes written so far are due at the rate; start is
	// moved forward when the writer fell behind, so nothing is made up.
	start := time.Now()
	var paced uint64 // bytes written since start
	for off := from; cfg.bytes == 0 || off < cfg.bytes; {
		b := buf
		if cfg.bytes > 0 {
			b = buf[:min(uint64(len(buf)), cfg.bytes-off)]
		}
		src.Fill(b, off)
		if _, err := w.Write(b); err != nil {
			return err
		}
		n := uint64(len(b))
		off += n
		written += n
		sinceCkpt += n
		if sinceCkpt >= cfg.ckptBytes {
			sinceCkpt = 0
			if err := checkpoint(ctl, written, off); err != nil {
				return err
			}
		}
		if cfg.rate == 0 {
			continue
		}
		paced += n
		due := start.Add(time.Duration(float64(paced) / float64(cfg.rate) * float64(time.Second)))
		now := time.Now()
		switch late := now.Sub(due); {
		case late > 50*time.Millisecond:
			// The reader held the writes up: restart the pace from now.
			start, paced = now, 0
		case late < 0:
			time.Sleep(-late)
		}
	}
	return nil
}

// checkpoint writes a checkpoint control line: out is this process's
// stdout bytes, the state the stream offset they reach.
func checkpoint(ctl io.Writer, out, offset uint64) error {
	b, err := json.Marshal(map[string]any{
		names.ControlKey: shim.KindCheckpoint,
		"out":            map[string]uint64{"bytes": out},
		"state":          state{Offset: offset},
	})
	if err != nil {
		return err
	}
	_, err = ctl.Write(append(b, '\n'))
	return err
}
