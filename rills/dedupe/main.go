// Command dedupe is the dedupe rill: a transform that writes a row only the
// first time its key is seen and drops the later rows with that key.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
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
	// Keys are the dot paths of the values that make a row's key; absent:
	// the whole line is the key.
	Keys []string `json:"keys"`
	// MaxKeys is the most distinct keys the node holds; absent:
	// defaultMaxKeys.
	MaxKeys *int `json:"maxKeys"`
}

const (
	defaultMaxKeys = 10_000_000
	maxMaxKeys     = 100_000_000
)

// check returns the parsed paths of keys, none for the whole line, and the
// most distinct keys.
func (c config) check() (paths [][]string, maxKeys int, err error) {
	if c.Keys != nil && len(c.Keys) == 0 {
		return nil, 0, errors.New("config: keys is empty: give a dot path, or leave keys out to compare whole lines")
	}
	seen := map[string]bool{}
	for i, k := range c.Keys {
		p, err := parsePath(k)
		if err != nil {
			return nil, 0, fmt.Errorf("config: keys[%d]: %v", i, err)
		}
		if seen[k] {
			return nil, 0, fmt.Errorf("config: keys: %q is given twice", k)
		}
		seen[k] = true
		paths = append(paths, p)
	}
	maxKeys = defaultMaxKeys
	if c.MaxKeys != nil {
		maxKeys = *c.MaxKeys
	}
	if maxKeys < 1 || maxKeys > maxMaxKeys {
		return nil, 0, fmt.Errorf("config: maxKeys is %d, want 1 to %d", maxKeys, maxMaxKeys)
	}
	return paths, maxKeys, nil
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
	if err := dedupe(ctx, configPath, stdin, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "dedupe: %v\n", err)
		return 1
	}
	return 0
}

func dedupe(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	paths, maxKeys, err := cfg.check()
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	flush := func() error {
		if err := w.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	}
	seen := map[hash]struct{}{}
	k := keyer{paths: paths}
	var read, written int64
	err = rill.Lines(ctx, stdin, flush, func(line []byte) error {
		read++
		key, err := k.key(line)
		if err != nil {
			return fmt.Errorf("line %d: %v", read, err)
		}
		if _, ok := seen[key]; ok {
			return nil
		}
		if len(seen) == maxKeys {
			return fmt.Errorf("line %d: more than %d distinct keys, the config's maxKeys: raise it and give the node more memory", read, maxKeys)
		}
		seen[key] = struct{}{}
		written++
		if _, err := w.Write(line); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	})
	if err != nil {
		_ = w.Flush()
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	fmt.Fprintf(stderr, "dedupe: read %d rows, wrote %d, dropped %d\n", read, written, read-written)
	return nil
}

// hash stands for a key in memory: the first 16 bytes of its SHA-256. Among
// 100 million keys the odds that any two share one are below 1 in 10^22.
type hash [16]byte

// keyer makes the keys of rows, reusing its buffers.
type keyer struct {
	paths   [][]string
	buf     []byte
	compact bytes.Buffer
}

// key is the hash of the line without LF, or of the values at the paths:
// each as it was written, without the whitespace between tokens, behind its
// length, so that no two lists of values make the same bytes. A path that
// leads nowhere counts as null.
func (k *keyer) key(line []byte) (hash, error) {
	if len(k.paths) == 0 {
		return sum(line[:len(line)-1]), nil
	}
	var row json.RawMessage
	if err := json.Unmarshal(line, &row); err != nil {
		return hash{}, fmt.Errorf("not JSON: %v", err)
	}
	k.buf = k.buf[:0]
	for _, p := range k.paths {
		k.compact.Reset()
		if err := json.Compact(&k.compact, lookup(row, p)); err != nil {
			return hash{}, fmt.Errorf("%s: %v", strings.Join(p, "."), err)
		}
		k.buf = binary.AppendUvarint(k.buf, uint64(k.compact.Len()))
		k.buf = append(k.buf, k.compact.Bytes()...)
	}
	return sum(k.buf), nil
}

func sum(b []byte) hash {
	s := sha256.Sum256(b)
	return hash(s[:len(hash{})])
}

var null = json.RawMessage("null")

// lookup follows path through objects (by key) and arrays (by index),
// leaving the value as it was written; a step that does not exist gives
// null.
func lookup(v json.RawMessage, path []string) json.RawMessage {
	for _, step := range path {
		switch first(v) {
		case '{':
			var obj map[string]json.RawMessage
			if json.Unmarshal(v, &obj) != nil {
				return null
			}
			next, ok := obj[step]
			if !ok {
				return null
			}
			v = next
		case '[':
			var arr []json.RawMessage
			i, err := strconv.Atoi(step)
			if err != nil || json.Unmarshal(v, &arr) != nil || i < 0 || i >= len(arr) {
				return null
			}
			v = arr[i]
		default:
			return null
		}
	}
	return v
}

func first(v json.RawMessage) byte {
	v = bytes.TrimLeft(v, " \t\r\n")
	if len(v) == 0 {
		return 0
	}
	return v[0]
}
