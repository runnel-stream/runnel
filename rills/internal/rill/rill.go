// Package rill holds what every starter rill shares: reading its config and
// claiming stdout for an output port with route control lines.
package rill

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"unicode/utf8"

	"runnel.stream/runnel/internal/names"
)

// ConfigPath is where the operator puts a node's config, params filled in.
const ConfigPath = names.ConfigFile

// ReadConfig decodes the JSON file at path into v. A missing or empty file
// leaves v as it is (a node without config). Unknown fields are refused, so
// a misspelt key fails the node instead of being ignored.
func ReadConfig(path string, v any) error {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if len(bytes.TrimSpace(b)) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("config %s: %w", path, err)
	}
	return nil
}

// SignalContext is cancelled on SIGTERM or SIGINT, which is how a node is
// stopped.
func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
}

// Run bounds of a Router: a run of rows for one port is claimed once it
// holds this many lines or bytes, well under the shim's limit on unclaimed
// stdout.
const (
	maxRunLines = 4096
	maxRunBytes = 1 << 20
)

// Router writes rows to stdout and claims each run of consecutive rows for
// the same port with one route control line on the control writer (stderr):
// {"runnel":"route","port":"…","lines":N}. Rows must end in LF.
type Router struct {
	out   *bufio.Writer
	ctl   io.Writer
	port  string
	lines int
	bytes int
}

// NewRouter writes rows to out and route lines to ctl.
func NewRouter(out, ctl io.Writer) *Router {
	return &Router{out: bufio.NewWriterSize(out, 64<<10), ctl: ctl}
}

// Write writes one row, ending in LF, for port.
func (r *Router) Write(port string, row []byte) error {
	if r.lines > 0 && (port != r.port || r.lines >= maxRunLines || r.bytes >= maxRunBytes) {
		if err := r.claim(); err != nil {
			return err
		}
	}
	r.port = port
	r.lines++
	r.bytes += len(row)
	_, err := r.out.Write(row)
	return err
}

// claim flushes the current run's rows and then claims them. Writing the
// rows first keeps the shim's queue of claims short.
func (r *Router) claim() error {
	if err := r.out.Flush(); err != nil {
		return err
	}
	line := make([]byte, 0, 64+len(r.port))
	line = append(line, `{"`+names.ControlKey+`":"route","port":`...)
	port, err := json.Marshal(r.port)
	if err != nil {
		return err
	}
	line = append(line, port...)
	line = append(line, `,"lines":`...)
	line = strconv.AppendInt(line, int64(r.lines), 10)
	line = append(line, "}\n"...)
	r.lines, r.bytes = 0, 0
	_, err = r.ctl.Write(line)
	return err
}

// Flush claims the last run and flushes stdout.
func (r *Router) Flush() error {
	if r.lines > 0 {
		return r.claim()
	}
	return r.out.Flush()
}

// ReadLine reads one line from br, LF included; a last line without LF gets
// one. It returns io.EOF only when nothing is left.
func ReadLine(br *bufio.Reader) ([]byte, error) {
	line, err := br.ReadBytes('\n')
	if len(line) > 0 && line[len(line)-1] != '\n' {
		line = append(line, '\n')
	}
	if err == io.EOF && len(line) > 0 {
		err = nil
	}
	return line, err
}

// Lines calls f for each line of r, LF included (a last line without one
// gets one). Before each read that may block it calls flush, so rows a
// transform holds are passed on while its input pauses. It returns nil at
// the end of r or when ctx ends, and the first error of f, flush or r.
func Lines(ctx context.Context, r io.Reader, flush func() error, f func(line []byte) error) error {
	br := bufio.NewReaderSize(r, 64<<10)
	for ctx.Err() == nil {
		if br.Buffered() == 0 {
			if err := flush(); err != nil {
				return err
			}
		}
		line, err := ReadLine(br)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading stdin: %w", err)
		}
		if err := f(line); err != nil {
			return err
		}
	}
	return nil
}

// Marshal is json.Marshal without HTML escaping: rows keep <, > and & as
// they are.
func Marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte{'\n'}), nil
}

// FlushingReader returns a reader of r that calls flush before every read
// of r. Under a buffered reader (bufio, encoding/csv) a read of r happens
// only when the buffer is empty, that is just before the reader may block,
// so rows held are passed on while the input pauses.
func FlushingReader(r io.Reader, flush func() error) io.Reader {
	return &flushingReader{r: r, flush: flush}
}

type flushingReader struct {
	r     io.Reader
	flush func() error
}

func (f *flushingReader) Read(p []byte) (int, error) {
	if err := f.flush(); err != nil {
		return 0, err
	}
	return f.r.Read(p)
}

// Delimiter checks a CSV delimiter from a config: one character, not a
// quote, CR or LF; "" is a comma.
func Delimiter(s string) (rune, error) {
	if s == "" {
		return ',', nil
	}
	r, size := utf8.DecodeRuneInString(s)
	if size != len(s) || r == utf8.RuneError || r == '"' || r == '\r' || r == '\n' {
		return 0, fmt.Errorf("config: delimiter %q must be one character other than a quote, CR or LF", s)
	}
	return r, nil
}

// Columns checks column names from a config: none empty, none twice.
func Columns(cols []string) error {
	seen := map[string]bool{}
	for i, c := range cols {
		if c == "" {
			return fmt.Errorf("columns[%d] is empty", i)
		}
		if seen[c] {
			return fmt.Errorf("columns: %q is given twice", c)
		}
		seen[c] = true
	}
	return nil
}

// DropAuthorityEnv unsets the variables Go on Linux takes its trusted
// certificate authorities from. The author of a Pipeline sets a node's
// environment, and a rill that sends a login over TLS must trust only what
// its image and its credential say: call this before any connection.
func DropAuthorityEnv() error {
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if err := os.Unsetenv(name); err != nil {
			return err
		}
	}
	return nil
}
