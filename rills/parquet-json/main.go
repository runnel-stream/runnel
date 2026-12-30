// Command parquet-json is the parquet-json rill: a transform that turns the
// rows of Parquet files, joined one after another, into JSON objects.
//
// It decodes the pages itself: a Parquet library trusts the sizes a file
// claims, and this rill reads files it knows nothing about (thrift.go,
// decode.go). parquet-go names the format's constants, and writes the files
// of the tests.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	// Columns are the top-level columns to read; absent: all.
	Columns []string `json:"columns"`
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := convert(ctx, configPath, stdin, stdout, stderr); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "parquet-json: %v\n", err)
		return 1
	}
	return 0
}

func convert(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if err := rill.Columns(cfg.Columns); err != nil {
		return fmt.Errorf("config: %v", err)
	}
	if cfg.Columns != nil && len(cfg.Columns) == 0 {
		return errors.New("config: columns is empty: name a column, or leave it out for all")
	}
	// A Parquet file's directory is at its end.
	tmp, err := os.CreateTemp("", "parquet-json-*.parquet")
	if err != nil {
		return err
	}
	defer func() {
		tmp.Close()
		os.Remove(tmp.Name())
	}()
	size, err := io.Copy(tmp, ctxReader{ctx, stdin})
	if err != nil {
		return fmt.Errorf("spooling the input: %w", err)
	}
	files, err := split(ctx, tmp, size)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	var rows int64
	for i, file := range files {
		n, err := writeFile(ctx, tmp, file, cfg.Columns, w)
		rows += n
		if err != nil {
			_ = w.Flush()
			if len(files) > 1 {
				return fmt.Errorf("file %d of %d: %w", i+1, len(files), err)
			}
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	fmt.Fprintf(stderr, "parquet-json: read %d files, wrote %d rows\n", len(files), rows)
	return nil
}

// writeFile writes the rows of one file and returns how many.
func writeFile(ctx context.Context, f io.ReaderAt, file extent, columns []string, w io.Writer) (int64, error) {
	b, err := readFooter(f, file.end)
	if err != nil {
		return 0, err
	}
	meta, err := parseFooter(b)
	if err != nil {
		return 0, err
	}
	root, leaves, err := buildSchema(meta.schema)
	if err != nil {
		return 0, err
	}
	if len(columns) > 0 {
		if err := root.choose(columns); err != nil {
			return 0, err
		}
	}
	p := &pages{f: f, file: file}
	defer p.close()
	for _, l := range root.leaves {
		l.col.leaf, l.col.p = l, p
	}
	var n int64
	var r row
	for i, g := range meta.groups {
		if len(g.chunks) != leaves {
			return n, fmt.Errorf("row group %d has %d columns, the schema %d: the footer is damaged", i+1, len(g.chunks), leaves)
		}
		for _, l := range root.leaves {
			if err := l.col.start(g.chunks[l.chunk]); err != nil {
				return n, fmt.Errorf("row group %d: %w", i+1, err)
			}
		}
		for range g.rows {
			if err := ctx.Err(); err != nil {
				return n, err
			}
			r.buf = r.buf[:0]
			if err := r.write(root); err != nil {
				return n, fmt.Errorf("row %d: %w", n+1, err)
			}
			r.buf = append(r.buf, '\n')
			if _, err := w.Write(r.buf); err != nil {
				return n, fmt.Errorf("writing: %w", err)
			}
			n++
		}
		for _, l := range root.leaves {
			if !l.col.end {
				return n, fmt.Errorf("row group %d: %w", i+1, l.col.wrap(errors.New("it has more values than the row group has rows")))
			}
		}
	}
	return n, nil
}

// ctxReader ends reading when ctx ends.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
