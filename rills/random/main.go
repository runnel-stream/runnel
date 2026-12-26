// Command random is the random rill: a source that writes random bytes or
// random lines, count of them or until it is stopped, at most at rate.
package main

import (
	"bufio"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Mode  string `json:"mode"`  // bytes|lines
	Count *int64 `json:"count"` // bytes or lines; absent: until stopped
	Rate  string `json:"rate"`  // N/s, N/m or N/h; absent: as fast as read
}

// lineBytes is how many random bytes a line carries, hex-encoded.
const lineBytes = 16

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdout, stderr io.Writer) int {
	if err := generate(ctx, configPath, stdout); err != nil {
		fmt.Fprintf(stderr, "random: %v\n", err)
		return 1
	}
	return 0
}

func generate(ctx context.Context, configPath string, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if cfg.Mode != "bytes" && cfg.Mode != "lines" {
		return fmt.Errorf("config: mode %q is not bytes or lines", cfg.Mode)
	}
	if cfg.Count != nil && *cfg.Count < 0 {
		return fmt.Errorf("config: count is %d, want 0 or more", *cfg.Count)
	}
	var perSec float64
	if cfg.Rate != "" {
		var err error
		if perSec, err = parseRate(cfg.Rate); err != nil {
			return err
		}
	}
	var seed [32]byte
	if _, err := crand.Read(seed[:]); err != nil {
		return err
	}
	src := rand.NewChaCha8(seed)
	w := bufio.NewWriterSize(stdout, 64<<10)
	start := time.Now()
	var done int64 // units written: bytes or lines
	var raw [4096]byte
	var line [2*lineBytes + 1]byte
	line[len(line)-1] = '\n'
	for cfg.Count == nil || done < *cfg.Count {
		if ctx.Err() != nil {
			break
		}
		n := int64(1) // units in this write
		if cfg.Mode == "bytes" {
			n = int64(len(raw))
			if cfg.Count != nil {
				n = min(n, *cfg.Count-done)
			}
			if perSec > 0 {
				n = min(n, max(1, int64(perSec/10)))
			}
		}
		if perSec > 0 {
			// Wait until the units written so far are due at the rate,
			// flushing first so they leave on time.
			due := start.Add(time.Duration(float64(done) / perSec * float64(time.Second)))
			if d := time.Until(due); d > 0 {
				if err := w.Flush(); err != nil {
					return err
				}
				select {
				case <-ctx.Done():
				case <-time.After(d):
				}
				if ctx.Err() != nil {
					break
				}
			}
		}
		var err error
		if cfg.Mode == "bytes" {
			src.Read(raw[:n])
			_, err = w.Write(raw[:n])
		} else {
			src.Read(raw[:lineBytes])
			hex.Encode(line[:], raw[:lineBytes])
			_, err = w.Write(line[:])
		}
		if err != nil {
			return err
		}
		done += n
	}
	return w.Flush()
}

// parseRate reads N/s, N/m or N/h as units per second.
func parseRate(s string) (float64, error) {
	num, unit, ok := strings.Cut(s, "/")
	n, err := strconv.ParseFloat(num, 64)
	if !ok || err != nil || !(n > 0) || math.IsInf(n, 0) {
		return 0, fmt.Errorf("config: rate %q is not N/s, N/m or N/h with N above 0", s)
	}
	switch unit {
	case "s":
		return n, nil
	case "m":
		return n / 60, nil
	case "h":
		return n / 3600, nil
	}
	return 0, errors.New("config: rate " + strconv.Quote(s) + " is not N/s, N/m or N/h")
}
