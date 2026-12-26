// Command json-csv is the json-csv rill: a transform that turns rows of
// JSON objects into CSV records, with a header line.
package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Delimiter string `json:"delimiter"`
	// Header: write the column names first (default true).
	Header *bool `json:"header"`
	// Columns are the columns in order; absent: the first row's fields.
	Columns []string `json:"columns"`
}

// maxDroppedNamed is how many dropped field names are logged.
const maxDroppedNamed = 20

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := convert(ctx, configPath, stdin, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "json-csv: %v\n", err)
		return 1
	}
	return 0
}

// field is one field of a row, its value as JSON.
type field struct {
	name  string
	value json.RawMessage
}

func convert(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) error {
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
	cw := csv.NewWriter(stdout)
	cw.Comma = delim
	flush := func() error {
		cw.Flush()
		if err := cw.Error(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	}
	cols := cfg.Columns
	index := map[string]int{}
	setColumns := func(c []string) error {
		cols = c
		for i, name := range cols {
			index[name] = i
		}
		if header {
			return cw.Write(cols)
		}
		return nil
	}
	if len(cols) > 0 {
		if err := setColumns(cols); err != nil {
			return err
		}
	}
	dropped := map[string]bool{}
	n := 0
	var rec []string
	err = rill.Lines(ctx, stdin, flush, func(line []byte) error {
		n++
		fields, err := object(line)
		if err != nil {
			return fmt.Errorf("line %d: %v", n, err)
		}
		if cols == nil {
			names := make([]string, len(fields))
			for i, f := range fields {
				names[i] = f.name
			}
			if err := rill.Columns(names); err != nil {
				return fmt.Errorf("line %d: the first row gives the columns: %v", n, err)
			}
			if err := setColumns(names); err != nil {
				return err
			}
		}
		rec = rec[:0]
		for range cols {
			rec = append(rec, "")
		}
		for _, f := range fields {
			i, ok := index[f.name]
			if !ok {
				if !dropped[f.name] && len(dropped) < maxDroppedNamed {
					fmt.Fprintf(stderr, "json-csv: field %q (first on line %d) is not a column: dropped\n", f.name, n)
				}
				dropped[f.name] = true
				continue
			}
			if rec[i], err = text(f.value); err != nil {
				return fmt.Errorf("line %d: %s: %v", n, f.name, err)
			}
		}
		return cw.Write(rec)
	})
	if err != nil {
		_ = flush()
		return err
	}
	return flush()
}

// object reads a JSON object's fields in their order.
func object(line []byte) ([]field, error) {
	dec := json.NewDecoder(bytes.NewReader(line))
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("not JSON: %v", err)
	}
	if tok != json.Delim('{') {
		return nil, errors.New("not a JSON object")
	}
	var out []field
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("not JSON: %v", err)
		}
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, fmt.Errorf("not JSON: %v", err)
		}
		out = append(out, field{name: tok.(string), value: v})
	}
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("not JSON: %v", err)
	}
	return out, nil
}

// text is a value as a CSV field: a string as it is, null as empty, a
// number or boolean as written, an object or array as compact JSON.
func text(v json.RawMessage) (string, error) {
	switch v[0] {
	case '"':
		var s string
		err := json.Unmarshal(v, &s)
		return s, err
	case 'n':
		return "", nil
	case '{', '[':
		var b bytes.Buffer
		err := json.Compact(&b, v)
		return b.String(), err
	}
	return string(v), nil
}
