// Command mock is the mock rill: a source for trying pipelines out. It
// writes the rows of its config, then count generated rows, and can fail on
// purpose after some rows or exit with a chosen code.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
)

type generate struct {
	Count  int               `json:"count"`
	Fields map[string]string `json:"fields"` // name → kind
}

type config struct {
	Rows      []json.RawMessage `json:"rows"`
	Generate  *generate         `json:"generate"`
	FailAfter *int              `json:"failAfter"`
	ExitCode  *int              `json:"exitCode"`
	DelayMs   int               `json:"delayMs"`
}

// The kinds of a generated field.
var kinds = []string{"seq", "int", "float", "bool", "string", "time"}

// timeBase is the time of generated row 1's time fields; each later row is
// a minute on.
var timeBase = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdout, stderr io.Writer) int {
	code, err := mock(ctx, configPath, stdout, stderr)
	if err != nil {
		fmt.Fprintf(stderr, "mock: %v\n", err)
		return 1
	}
	return code
}

// mock writes the rows and returns the exit code to end with.
func mock(ctx context.Context, configPath string, stdout, stderr io.Writer) (int, error) {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return 0, err
	}
	if err := check(cfg); err != nil {
		return 0, err
	}
	code := 0
	if cfg.ExitCode != nil {
		code = *cfg.ExitCode
	}
	if cfg.FailAfter != nil && cfg.ExitCode == nil {
		code = 1
	}
	total := len(cfg.Rows)
	if cfg.Generate != nil {
		total += cfg.Generate.Count
	}
	limit := total
	if cfg.FailAfter != nil && *cfg.FailAfter < total {
		limit = *cfg.FailAfter
	}
	w := bufio.NewWriter(stdout)
	delay := time.Duration(cfg.DelayMs) * time.Millisecond
	for i := range limit {
		if i > 0 && delay > 0 {
			if err := w.Flush(); err != nil {
				return 0, err
			}
			select {
			case <-ctx.Done():
			case <-time.After(delay):
			}
		}
		if ctx.Err() != nil {
			return 0, w.Flush()
		}
		var row []byte
		if i < len(cfg.Rows) {
			row = render(cfg.Rows[i])
		} else {
			row = generated(cfg.Generate.Fields, i-len(cfg.Rows)+1)
		}
		if _, err := w.Write(row); err != nil {
			return 0, err
		}
	}
	if err := w.Flush(); err != nil {
		return 0, err
	}
	if cfg.FailAfter != nil && *cfg.FailAfter < total {
		fmt.Fprintf(stderr, "mock: failing on purpose after %d rows with exit code %d\n", limit, code)
	}
	return code, nil
}

func check(cfg config) error {
	if g := cfg.Generate; g != nil {
		if g.Count < 0 {
			return fmt.Errorf("config: generate.count is %d, want 0 or more", g.Count)
		}
		for name, kind := range g.Fields {
			if !slices.Contains(kinds, kind) {
				return fmt.Errorf("config: generate.fields.%s: kind %q is not one of %v", name, kind, kinds)
			}
		}
	}
	if cfg.FailAfter != nil && *cfg.FailAfter < 0 {
		return fmt.Errorf("config: failAfter is %d, want 0 or more", *cfg.FailAfter)
	}
	if cfg.ExitCode != nil && (*cfg.ExitCode < 0 || *cfg.ExitCode > 255) {
		return fmt.Errorf("config: exitCode is %d, want 0 to 255", *cfg.ExitCode)
	}
	if cfg.DelayMs < 0 {
		return fmt.Errorf("config: delayMs is %d, want 0 or more", cfg.DelayMs)
	}
	return nil
}

// render gives a string row as it is and any other row as compact JSON,
// ending in LF.
func render(v json.RawMessage) []byte {
	var s string
	if err := json.Unmarshal(v, &s); err == nil {
		return append([]byte(s), '\n')
	}
	var buf bytes.Buffer
	json.Compact(&buf, v) // valid: it was decoded from the config
	buf.WriteByte('\n')
	return buf.Bytes()
}

// generated is generated row n (from 1). Its values depend on n alone, so
// every attempt writes the same rows.
func generated(fields map[string]string, n int) []byte {
	rng := rand.New(rand.NewPCG(uint64(n), 0x6d6f636b))
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	slices.Sort(names) // the same random draws for the same fields
	row := make(map[string]any, len(fields))
	for _, name := range names {
		switch fields[name] {
		case "seq":
			row[name] = n
		case "int":
			row[name] = rng.IntN(1000)
		case "float":
			row[name] = float64(rng.IntN(1000000)) / 1000
		case "bool":
			row[name] = rng.IntN(2) == 1
		case "string":
			b := make([]byte, 8)
			for i := range b {
				b[i] = 'a' + byte(rng.IntN(26))
			}
			row[name] = string(b)
		case "time":
			row[name] = timeBase.Add(time.Duration(n-1) * time.Minute).Format(time.RFC3339)
		}
	}
	b, _ := json.Marshal(row) // only plain values
	return append(b, '\n')
}
