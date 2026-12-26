// Command json-map is the json-map rill: a transform that builds each output
// row from fields picked out of the input row by dot paths.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Fields fields `json:"fields"`
}

// field is one output field and the path of its value.
type field struct {
	out  string
	key  []byte // out, JSON-encoded
	path []string
}

// fields keeps the config's order of the fields object.
type fields []field

func (f *fields) UnmarshalJSON(b []byte) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok != json.Delim('{') {
		return errors.New("fields must be an object of output field to dot path")
	}
	seen := map[string]bool{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		out := tok.(string)
		var path string
		if err := dec.Decode(&path); err != nil {
			return fmt.Errorf("fields.%s: the path must be a string", out)
		}
		if seen[out] {
			return fmt.Errorf("fields: %q is given twice", out)
		}
		seen[out] = true
		parts, err := parsePath(path)
		if err != nil {
			return fmt.Errorf("fields.%s: %v", out, err)
		}
		key, _ := rill.Marshal(out)
		*f = append(*f, field{out: out, key: key, path: parts})
	}
	return nil
}

func parsePath(p string) ([]string, error) {
	if p == "" {
		return nil, errors.New("the path is empty")
	}
	parts := strings.Split(p, ".")
	for _, s := range parts {
		if s == "" {
			return nil, fmt.Errorf("path %q has an empty step", p)
		}
	}
	return parts, nil
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := mapRows(ctx, configPath, stdin, stdout); err != nil {
		fmt.Fprintf(stderr, "json-map: %v\n", err)
		return 1
	}
	return 0
}

func mapRows(ctx context.Context, configPath string, stdin io.Reader, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if len(cfg.Fields) == 0 {
		return errors.New("config: fields is required: an object of output field to dot path")
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	flush := func() error {
		if err := w.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	}
	n := 0
	var buf []byte
	err := rill.Lines(ctx, stdin, flush, func(line []byte) error {
		n++
		var row any
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber() // numbers are written as they were read
		if err := dec.Decode(&row); err != nil {
			return fmt.Errorf("line %d: not JSON: %v", n, err)
		}
		buf = append(buf[:0], '{')
		for i, f := range cfg.Fields {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, f.key...)
			buf = append(buf, ':')
			v, err := rill.Marshal(lookup(row, f.path))
			if err != nil {
				return fmt.Errorf("line %d: %s: %v", n, f.out, err)
			}
			buf = append(buf, v...)
		}
		buf = append(buf, '}', '\n')
		_, err := w.Write(buf)
		return err
	})
	if err != nil {
		_ = w.Flush()
		return err
	}
	return flush()
}

// lookup follows path through objects (by key) and arrays (by index); a
// step that does not exist gives nil.
func lookup(v any, path []string) any {
	for _, step := range path {
		switch c := v.(type) {
		case map[string]any:
			v = c[step]
		case []any:
			i, err := strconv.Atoi(step)
			if err != nil || i < 0 || i >= len(c) {
				return nil
			}
			v = c[i]
		default:
			return nil
		}
	}
	return v
}
