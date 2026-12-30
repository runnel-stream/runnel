// Command json-parquet is the json-parquet rill: a transform that writes
// rows of JSON objects as one Parquet file, whose columns its config names.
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
	"unicode/utf8"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"

	"runnel.stream/runnel/rills/internal/rill"
)

// version is the descriptor's; readers of the file see it.
const version = "0.1.0"

type config struct {
	Columns []columnConfig `json:"columns"`
	// Compression: snappy (default), zstd, gzip or none.
	Compression string `json:"compression"`
	// RowGroupRows is how many rows a row group has at most.
	RowGroupRows *int `json:"rowGroupRows"`
	// UnknownFields: a field that is not a column is dropped (ignore, the
	// default) or fails the node (fail).
	UnknownFields string `json:"unknownFields"`
}

const (
	defaultRowGroupRows = 100_000
	maxRowGroupRows     = 10_000_000
	// maxDictionaryBytes is where a column of strings stops being written
	// as references to its distinct values.
	maxDictionaryBytes = 1 << 20
	// maxValueBytes bounds one string, bytes or JSON value.
	maxValueBytes = 128 << 20
	// maxDroppedNamed is how many dropped field names are logged.
	maxDroppedNamed = 20
	// A batch of rows goes to the writer at once.
	batchRows  = 128
	batchBytes = 1 << 20
)

// Variables for the tests.
var (
	// rowGroupBytes of input end a row group, however few rows it has: the
	// writer holds a row group in memory.
	rowGroupBytes = 128 << 20
	// maxBoundsBytes bounds the smallest and largest values of the row
	// groups, which the file's footer holds, and so the memory.
	maxBoundsBytes = 48 << 20
)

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
		fmt.Fprintf(stderr, "json-parquet: %v\n", err)
		return 1
	}
	return 0
}

// options are a checked config.
type options struct {
	cols          []*column
	codec         compress.Codec
	rowGroupRows  int
	unknownFields bool // they fail the node
}

func check(cfg config) (*options, error) {
	if len(cfg.Columns) == 0 {
		return nil, errors.New("config: columns is required: name each column and its type")
	}
	o := &options{rowGroupRows: defaultRowGroupRows}
	names := make([]string, len(cfg.Columns))
	for i, c := range cfg.Columns {
		names[i] = c.Name
		if c.Name == "" {
			return nil, fmt.Errorf("config: columns[%d] has no name", i)
		}
		col, err := newColumn(c)
		if err != nil {
			return nil, fmt.Errorf("config: columns[%d] (%q): %v", i, c.Name, err)
		}
		o.cols = append(o.cols, col)
	}
	if err := rill.Columns(names); err != nil {
		return nil, fmt.Errorf("config: %v", err)
	}
	switch cfg.Compression {
	case "", "snappy":
		o.codec = &parquet.Snappy
	case "zstd":
		o.codec = &parquet.Zstd
	case "gzip":
		o.codec = &parquet.Gzip
	case "none":
		o.codec = &parquet.Uncompressed
	default:
		return nil, fmt.Errorf("config: compression %q is not snappy, zstd, gzip or none", cfg.Compression)
	}
	if n := cfg.RowGroupRows; n != nil {
		if *n < 1 || *n > maxRowGroupRows {
			return nil, fmt.Errorf("config: rowGroupRows %d is not between 1 and %d", *n, maxRowGroupRows)
		}
		o.rowGroupRows = *n
	}
	switch cfg.UnknownFields {
	case "", "ignore":
	case "fail":
		o.unknownFields = true
	default:
		return nil, fmt.Errorf("config: unknownFields %q is not ignore or fail", cfg.UnknownFields)
	}
	return o, nil
}

func convert(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	o, err := check(cfg)
	if err != nil {
		return err
	}
	index := map[string]int{}
	for i, c := range o.cols {
		index[c.name] = i
	}
	out := &counter{w: bufio.NewWriterSize(stdout, 64<<10)}
	f := newFile(out, o)
	dropped := map[string]bool{}
	var n int64
	row := make(parquet.Row, len(o.cols))
	// Nothing is passed on when the input pauses: a row group is written
	// whole.
	err = rill.Lines(ctx, stdin, func() error { return nil }, func(line []byte) error {
		n++
		clear(row)
		err := fields(line, func(name string, raw json.RawMessage) error {
			i, ok := index[name]
			if !ok {
				if o.unknownFields {
					return fmt.Errorf("field %q is not a column", shown(name))
				}
				if len(dropped) < maxDroppedNamed && !dropped[name] {
					dropped[name] = true
					fmt.Fprintf(stderr, "json-parquet: field %q (first on line %d) is not a column: dropped\n", shown(name), n)
				}
				return nil
			}
			c := o.cols[i]
			if raw[0] == 'n' { // null
				return nil
			}
			v, err := c.parse(raw)
			if err != nil {
				return fmt.Errorf("column %q: %v", name, err)
			}
			if k := v.Kind(); k == parquet.ByteArray && len(v.ByteArray()) > maxValueBytes {
				return fmt.Errorf("column %q: the value is more than %d bytes", name, maxValueBytes)
			}
			row[i] = v
			return nil
		})
		if err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		for i, c := range o.cols {
			switch {
			case !row[i].IsNull() && c.optional:
				row[i] = row[i].Level(0, 1, i)
			case row[i].IsNull() && !c.optional:
				return fmt.Errorf("line %d: column %q: the value is missing or null, and the column is not optional", n, c.name)
			default:
				row[i] = row[i].Level(0, 0, i)
			}
		}
		if err := f.write(row, len(line)); err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		return nil
	})
	if err == nil {
		err = ctx.Err() // stopped: the file has no end
	}
	if err != nil {
		return err
	}
	if err := f.close(); err != nil {
		return err
	}
	if err := out.w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	fmt.Fprintf(stderr, "json-parquet: wrote %d rows in %d row groups, %d bytes\n", n, f.groups, out.n)
	return nil
}

// fields calls f with each field of a line, which must be one JSON object
// that has no field twice.
func fields(line []byte, f func(name string, raw json.RawMessage) error) error {
	if !utf8.Valid(line) {
		return errors.New("not JSON: the line is not UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	tok, err := dec.Token()
	if err != nil {
		return notJSON(dec, err)
	}
	if tok != json.Delim('{') {
		return errors.New("not a JSON object")
	}
	seen := map[string]bool{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return notJSON(dec, err)
		}
		name := tok.(string)
		if seen[name] {
			return fmt.Errorf("field %q is there twice", shown(name))
		}
		seen[name] = true
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return notJSON(dec, err)
		}
		if err := f(name, raw); err != nil {
			return err
		}
	}
	if _, err := dec.Token(); err != nil {
		return notJSON(dec, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("not JSON: there is more after the object")
	}
	return nil
}

// notJSON is the error of a line that dec cannot read. The decoder's own
// holds a character of the line.
func notJSON(dec *json.Decoder, err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errors.New("not JSON: the line ends too early")
	}
	return fmt.Errorf("not JSON after byte %d", dec.InputOffset())
}

// file writes rows to a Parquet file, a row group at a time.
type file struct {
	w      *parquet.Writer
	o      *options
	batch  []parquet.Row
	size   int // of the batch's lines
	rows   int // in the row group
	bytes  int // of the row group's lines
	groups int
	// bounds are each column's smallest and largest value in the row
	// group, held is the size of those of the groups before.
	bounds [][2][]byte
	held   int
}

func newFile(w io.Writer, o *options) *file {
	return &file{o: o, bounds: make([][2][]byte, len(o.cols)), w: parquet.NewWriter(w, schema(o.cols),
		parquet.Compression(o.codec),
		// The first version of data pages: every reader knows it.
		parquet.DataPageVersion(1),
		parquet.DictionaryMaxBytes(maxDictionaryBytes),
		parquet.CreatedBy("runnel json-parquet", version, ""),
	)}
}

// write takes one row, whose line had size bytes.
func (f *file) write(row parquet.Row, size int) error {
	for i, v := range row {
		if v.Kind() != parquet.ByteArray || v.IsNull() {
			continue
		}
		b, held := v.ByteArray(), &f.bounds[i]
		if held[0] == nil || bytes.Compare(b, held[0]) < 0 {
			held[0] = append([]byte{}, b...)
		}
		if held[1] == nil || bytes.Compare(b, held[1]) > 0 {
			held[1] = append([]byte{}, b...)
		}
	}
	f.batch = append(f.batch, row.Clone())
	f.size += size
	f.rows++
	f.bytes += size
	if f.rows >= f.o.rowGroupRows || f.bytes >= rowGroupBytes {
		return f.flush()
	}
	if len(f.batch) >= batchRows || f.size >= batchBytes {
		return f.pass()
	}
	return nil
}

// pass gives the batch to the writer.
func (f *file) pass() error {
	if _, err := f.w.WriteRows(f.batch); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	clear(f.batch)
	f.batch, f.size = f.batch[:0], 0
	return nil
}

// flush ends the row group.
func (f *file) flush() error {
	if f.rows == 0 {
		return nil
	}
	if err := f.pass(); err != nil {
		return err
	}
	for i := range f.bounds {
		f.held += len(f.bounds[i][0]) + len(f.bounds[i][1])
		f.bounds[i] = [2][]byte{}
	}
	if f.held > maxBoundsBytes {
		return fmt.Errorf("the smallest and largest value of each column and row group, which the end of the file holds, take more than %d bytes: write such long values to several files, or not to Parquet", maxBoundsBytes)
	}
	if err := f.w.Flush(); err != nil {
		if errors.Is(err, parquet.ErrTooManyRowGroups) {
			return fmt.Errorf("the file would have more than %d row groups: raise rowGroupRows, or write several files", parquet.MaxRowGroups)
		}
		return fmt.Errorf("writing: %w", err)
	}
	f.groups++
	f.rows, f.bytes = 0, 0
	return nil
}

func (f *file) close() error {
	if err := f.flush(); err != nil {
		return err
	}
	if err := f.w.Close(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	return nil
}

// counter counts the bytes written.
type counter struct {
	w *bufio.Writer
	n int64
}

func (c *counter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
