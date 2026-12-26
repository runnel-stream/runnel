// Command csv-json is the csv-json rill: a transform that turns CSV into
// one JSON row per record, an object keyed by the header or an array.
package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Delimiter string `json:"delimiter"`
	// Header: the first record names the fields (default true).
	Header *bool `json:"header"`
	// Columns names the fields instead of the header.
	Columns []string `json:"columns"`
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := convert(ctx, configPath, stdin, stdout); err != nil {
		fmt.Fprintf(stderr, "csv-json: %v\n", err)
		return 1
	}
	return 0
}

func convert(ctx context.Context, configPath string, stdin io.Reader, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	delim, err := rill.Delimiter(cfg.Delimiter)
	if err != nil {
		return err
	}
	if err := rill.Columns(cfg.Columns); err != nil {
		return fmt.Errorf("config: %v", err)
	}
	header := cfg.Header == nil || *cfg.Header
	w := bufio.NewWriterSize(stdout, 64<<10)
	flush := func() error { return w.Flush() }
	cr := csv.NewReader(rill.FlushingReader(stdin, flush))
	cr.Comma = delim
	cr.ReuseRecord = true
	cols := cfg.Columns
	var keys [][]byte // cols, JSON-encoded
	if len(cols) > 0 {
		cr.FieldsPerRecord = len(cols)
	}
	first := true
	var buf []byte
	for ctx.Err() == nil {
		rec, err := cr.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = w.Flush()
			return err // a *csv.ParseError names the line
		}
		if first {
			first = false
			rec[0] = strings.TrimPrefix(rec[0], "\ufeff")
			if header {
				if len(cols) == 0 {
					cols = append([]string(nil), rec...)
					if err := headerColumns(cols); err != nil {
						return err
					}
				}
				continue
			}
		}
		if len(cols) > 0 && keys == nil {
			for _, c := range cols {
				k, _ := rill.Marshal(c)
				keys = append(keys, k)
			}
		}
		buf = buf[:0]
		if keys == nil {
			v, err := rill.Marshal(rec)
			if err != nil {
				return err
			}
			buf = append(buf, v...)
		} else {
			buf = append(buf, '{')
			for i, k := range keys {
				if i > 0 {
					buf = append(buf, ',')
				}
				buf = append(buf, k...)
				buf = append(buf, ':')
				v, _ := rill.Marshal(rec[i])
				buf = append(buf, v...)
			}
			buf = append(buf, '}')
		}
		buf = append(buf, '\n')
		if _, err := w.Write(buf); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	return nil
}

// headerColumns checks the names a header gives: none empty, none twice.
func headerColumns(cols []string) error {
	seen := map[string]bool{}
	for i, c := range cols {
		if c == "" {
			return fmt.Errorf("header: column %d has no name: give columns in the config", i+1)
		}
		if seen[c] {
			return fmt.Errorf("header: duplicate column %q: give columns in the config", c)
		}
		seen[c] = true
	}
	return nil
}
