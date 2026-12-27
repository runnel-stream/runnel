// Command json-split is the json-split rill: a transform that writes one
// row for each element of an array inside each JSON value it reads.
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
	Path    string `json:"path"`
	With    fields `json:"with"`
	Missing string `json:"missing"`
}

// field is one field added to every element and the path of its value in
// the value the element was taken out of.
type field struct {
	out  string
	key  []byte // out, JSON-encoded
	path []string
}

// fields keeps the config's order of the with object.
type fields []field

func (f *fields) UnmarshalJSON(b []byte) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok != json.Delim('{') {
		return errors.New("with must be an object of output field to dot path")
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
			return fmt.Errorf("with.%s: the path must be a string", out)
		}
		if seen[out] {
			return fmt.Errorf("with: %q is given twice", out)
		}
		seen[out] = true
		parts, err := parsePath(path)
		if err != nil {
			return fmt.Errorf("with.%s: %v", out, err)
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
	if err := split(ctx, configPath, stdin, stdout); err != nil {
		fmt.Fprintf(stderr, "json-split: %v\n", err)
		return 1
	}
	return 0
}

func split(ctx context.Context, configPath string, stdin io.Reader, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	var path []string
	if cfg.Path != "" {
		var err error
		if path, err = parsePath(cfg.Path); err != nil {
			return fmt.Errorf("config: path: %v", err)
		}
	}
	switch cfg.Missing {
	case "", "fail", "skip":
	default:
		return fmt.Errorf("config: missing %q is neither fail nor skip", cfg.Missing)
	}
	skipMissing := cfg.Missing == "skip"
	where := "the value"
	if path != nil {
		where = cfg.Path
	}

	w := bufio.NewWriterSize(stdout, 64<<10)
	flush := func() error {
		if err := w.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	}
	// The input is a sequence of JSON values, each on a line of its own or
	// over many: a decoder reads both. Rows held are passed on before a
	// read that may block.
	dec := json.NewDecoder(rill.FlushingReader(stdin, flush))
	var buf []byte
	var compact bytes.Buffer
	for n := 1; ctx.Err() == nil; n++ {
		var value json.RawMessage
		err := dec.Decode(&value)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = w.Flush()
			var syn *json.SyntaxError
			if errors.As(err, &syn) || errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("value %d: not JSON: %v", n, err)
			}
			return fmt.Errorf("reading stdin: %w", err)
		}
		list, ok := lookup(value, path)
		if !ok || isNull(list) {
			if skipMissing {
				continue
			}
			_ = w.Flush()
			return fmt.Errorf("value %d: %s is not there or null; with missing: skip such a value gives no rows", n, where)
		}
		var elems []json.RawMessage
		if first(list) != '[' || json.Unmarshal(list, &elems) != nil {
			_ = w.Flush()
			return fmt.Errorf("value %d: %s is not an array", n, where)
		}
		// What every element of this value gets.
		var extra []byte
		for _, f := range cfg.With {
			v, ok := lookup(value, f.path)
			if !ok {
				v = json.RawMessage("null")
			}
			compact.Reset()
			if err := json.Compact(&compact, v); err != nil {
				return fmt.Errorf("value %d: with.%s: %v", n, f.out, err)
			}
			extra = append(extra, ',')
			extra = append(extra, f.key...)
			extra = append(extra, ':')
			extra = append(extra, compact.Bytes()...)
		}
		for i, e := range elems {
			compact.Reset()
			if err := json.Compact(&compact, e); err != nil {
				return fmt.Errorf("value %d: element %d: %v", n, i, err)
			}
			buf = append(buf[:0], compact.Bytes()...)
			if len(extra) > 0 {
				var keys map[string]json.RawMessage
				if first(e) != '{' || json.Unmarshal(e, &keys) != nil {
					_ = w.Flush()
					return fmt.Errorf("value %d: element %d of %s is not an object: with adds fields to objects only", n, i, where)
				}
				for _, f := range cfg.With {
					if _, clash := keys[f.out]; clash {
						_ = w.Flush()
						return fmt.Errorf("value %d: element %d of %s has a field %q already: give with another name for it", n, i, where, f.out)
					}
				}
				buf = buf[:len(buf)-1] // the closing brace
				if len(keys) == 0 {
					buf = append(buf, extra[1:]...)
				} else {
					buf = append(buf, extra...)
				}
				buf = append(buf, '}')
			}
			buf = append(buf, '\n')
			if _, err := w.Write(buf); err != nil {
				return fmt.Errorf("writing: %w", err)
			}
		}
	}
	return flush()
}

func first(v json.RawMessage) byte {
	v = bytes.TrimLeft(v, " \t\r\n")
	if len(v) == 0 {
		return 0
	}
	return v[0]
}

func isNull(v json.RawMessage) bool { return first(v) == 'n' }

// lookup follows path through objects (by key) and arrays (by index),
// leaving every value as it was written. ok is false when a step does not
// exist.
func lookup(v json.RawMessage, path []string) (json.RawMessage, bool) {
	for _, step := range path {
		switch first(v) {
		case '{':
			var obj map[string]json.RawMessage
			if json.Unmarshal(v, &obj) != nil {
				return nil, false
			}
			next, ok := obj[step]
			if !ok {
				return nil, false
			}
			v = next
		case '[':
			var arr []json.RawMessage
			i, err := strconv.Atoi(step)
			if err != nil || json.Unmarshal(v, &arr) != nil || i < 0 || i >= len(arr) {
				return nil, false
			}
			v = arr[i]
		default:
			return nil, false
		}
	}
	return v, true
}
