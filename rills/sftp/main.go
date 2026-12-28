// Command sftp is the sftp rill: it works with the files of an SFTP server.
// Mode list writes a row per file, read writes the content of files, and
// write puts the whole input into one file.
package main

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
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rill"
)

// options are what main fixes and tests change.
type options struct {
	configPath       string
	credentialsDir   string
	keepAlive        time.Duration // between two questions to the server
	keepAliveTimeout time.Duration // for an answer
	stopGrace        time.Duration // mode write: to remove the temporary file
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, credentialsDir: CredentialsDir,
		keepAlive: 30 * time.Second, keepAliveTimeout: 2 * time.Minute, stopGrace: 10 * time.Second},
		os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code.
func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	scrub := &scrubber{}
	log := func(format string, args ...any) {
		fmt.Fprintf(stderr, "sftp: %s\n", logText(scrub.scrub(fmt.Sprintf(format, args...))))
	}
	if err := work(ctx, o, scrub, log, stdin, stdout); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		log("%v", err)
		return 1
	}
	return 0
}

// Bounds of a log line, whose paths and server answers may be long.
const (
	maxLogWord = 200
	maxLogLine = 2000
)

var longWordRE = regexp.MustCompile(`\S{201,}`)

// logText is text, free of secrets, as one line of a sensible length.
func logText(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, text)
	text = strings.Join(strings.Fields(text), " ")
	text = longWordRE.ReplaceAllStringFunc(text, func(w string) string {
		return strings.ToValidUTF8(w[:maxLogWord], "") + "…"
	})
	if len(text) > maxLogLine {
		text = strings.ToValidUTF8(text[:maxLogLine], "") + "…"
	}
	return text
}

func work(ctx context.Context, o options, scrub *scrubber, log func(string, ...any), stdin io.Reader, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	if err := cfg.check(); err != nil {
		return err
	}
	sec, err := cfg.readSecrets(o.credentialsDir, scrub, log)
	if err != nil {
		return err
	}
	grace := time.Duration(0)
	if cfg.Mode == modeWrite {
		grace = o.stopGrace
	}
	r, err := connect(ctx, o, &cfg, sec, grace, log)
	if err != nil {
		return err
	}
	defer r.close()
	switch cfg.Mode {
	case modeList:
		return list(r, &cfg, log, stdout)
	case modeRead:
		return read(r, &cfg, log, stdin, stdout)
	}
	return write(r, &cfg, log, stdin)
}

// file is the row of a file.
type file struct {
	Path         string    `json:"path"`
	Name         string    `json:"name"`
	Size         int64     `json:"size"`
	LastModified time.Time `json:"lastModified"`
}

// tempRE is the name mode write gives a file until it is whole.
var tempRE = regexp.MustCompile(`^\..*\.runnel-tmp-[0-9a-f]{16}$`)

func list(r *remote, cfg *config, log func(string, ...any), stdout io.Writer) error {
	var files []file
	other := 0
	dirs := []string{path.Clean(cfg.Path)}
	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]
		entries, err := r.ReadDirContext(r.ctx, dir)
		if err != nil {
			return fmt.Errorf("listing %s: %w", show(dir), explain(err))
		}
		for _, e := range entries {
			p := path.Join(dir, e.Name())
			if e.IsDir() {
				if cfg.Recursive {
					dirs = append(dirs, p)
				}
				continue
			}
			if ok, _ := path.Match(cfg.Glob, e.Name()); cfg.Glob != "" && !ok || tempRE.MatchString(e.Name()) {
				continue
			}
			if e.Mode()&fs.ModeSymlink != 0 {
				// A link counts as the file it leads to. Links to directories
				// are not followed: they may lead in a circle.
				if e, err = r.Stat(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
					return fmt.Errorf("listing %s: %w", show(p), explain(err))
				}
			}
			if err != nil || !e.Mode().IsRegular() {
				err = nil
				other++
				continue
			}
			if !utf8.ValidString(p) {
				return fmt.Errorf("listing %s: the name is not UTF-8, so a row cannot hold it", show(p))
			}
			files = append(files, file{Path: p, Name: path.Base(p), Size: e.Size(), LastModified: e.ModTime().UTC()})
		}
	}
	slices.SortFunc(files, func(a, b file) int { return strings.Compare(a.Path, b.Path) })
	w := bufio.NewWriterSize(stdout, 64<<10)
	for _, f := range files {
		b, err := rill.Marshal(f)
		if err != nil {
			return err
		}
		w.Write(b)
		if err := w.WriteByte('\n'); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	log("%d rows from %s", len(files), show(cfg.Path))
	if other > 0 {
		log("left out %d entries that are no files: broken links, links to directories, devices", other)
	}
	return nil
}

// source is a file that was read, as it was when it was opened.
type source struct {
	path  string
	size  int64
	mtime time.Time
}

// reader is the work of mode read.
type reader struct {
	r     *remote
	cfg   *config
	log   func(string, ...any)
	w     *bufio.Writer
	files int
	bytes int64

	done    []source        // to delete or move at the end, each once
	seen    map[string]bool // their paths
	targets map[string]bool // where they go
}

func read(r *remote, cfg *config, log func(string, ...any), stdin io.Reader, stdout io.Writer) error {
	rd := &reader{r: r, cfg: cfg, log: log, w: bufio.NewWriterSize(stdout, 256<<10),
		seen: map[string]bool{}, targets: map[string]bool{}}
	if cfg.AfterRead == afterMove {
		// Before anything is read: a wrong moveTo must not cost a read.
		if err := checkMoveTo(r, cfg); err != nil {
			return err
		}
	}
	if err := rd.all(stdin); err != nil {
		return err
	}
	log("read %d files, %d bytes", rd.files, rd.bytes)
	return rd.finish()
}

// checkMoveTo makes sure that moveTo is a directory, making it with
// createDirs.
func checkMoveTo(r *remote, cfg *config) error {
	dir := path.Clean(cfg.MoveTo)
	st, err := r.Stat(dir)
	switch {
	case err == nil && !st.IsDir():
		return fmt.Errorf("moveTo: %s exists on the server and is not a directory", show(dir))
	case err == nil:
		return nil
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("moveTo %s: %w", show(dir), explain(err))
	case !cfg.CreateDirs:
		return fmt.Errorf("moveTo: the directory %s does not exist on the server: make it, or set createDirs: true, which makes it", show(dir))
	}
	if err := r.MkdirAll(dir); err != nil {
		return fmt.Errorf("moveTo: making the directory %s: %w", show(dir), explain(err))
	}
	return nil
}

func (rd *reader) all(stdin io.Reader) error {
	if rd.cfg.Paths != nil {
		for _, p := range rd.cfg.Paths {
			if err := rd.file(p); err != nil {
				return err
			}
		}
		return nil
	}
	n := 0
	err := rill.Lines(rd.r.ctx, &input{ctx: rd.r.ctx, r: stdin}, func() error { return nil }, func(line []byte) error {
		n++
		p, err := rowPath(line)
		if err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		if err := rd.file(p); err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		return nil
	})
	if err == nil && rd.r.ctx.Err() != nil {
		err = context.Cause(rd.r.ctx) // Lines ends without an error then
	}
	return err
}

// rowPath is the path in an input row: the field path of a JSON object, or
// the whole line.
func rowPath(line []byte) (string, error) {
	line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
	p := string(line)
	if t := bytes.TrimSpace(line); len(t) > 0 && t[0] == '{' {
		var row struct {
			Path *string `json:"path"`
		}
		if err := json.Unmarshal(t, &row); err != nil {
			return "", errors.New("the row is not a JSON object with the path of a file in its field path")
		}
		if row.Path == nil {
			return "", errors.New("the row has no field path")
		}
		p = *row.Path
	}
	if err := checkPath(p); err != nil {
		return "", fmt.Errorf("the path %w", err)
	}
	return p, nil
}

// file writes the content of the file at p.
func (rd *reader) file(p string) error {
	if err := rd.r.ctx.Err(); err != nil {
		return context.Cause(rd.r.ctx)
	}
	clean := path.Clean(p)
	act := rd.cfg.AfterRead != afterNone && !rd.seen[clean]
	if act && rd.cfg.AfterRead == afterMove {
		to := rd.target(clean)
		if rd.targets[to] {
			return fmt.Errorf("%s: another file read before moves to %s too", show(p), show(to))
		}
		if _, err := rd.r.Lstat(to); err == nil {
			return fmt.Errorf("%s: %s is there already, and moving does not replace files", show(p), show(to))
		} else if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%s: %w", show(to), explain(err))
		}
		rd.targets[to] = true
	}
	f, err := rd.r.Open(clean)
	if err != nil {
		hint := ""
		if rd.cfg.AfterRead != afterNone && errors.Is(err, fs.ErrNotExist) {
			hint = " (an earlier try of this node may have deleted or moved it)"
		}
		return fmt.Errorf("%s: %w%s", show(p), explain(err), hint)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("%s: %w", show(p), explain(err))
	}
	if st.IsDir() {
		return fmt.Errorf("%s is a directory", show(p))
	}
	if !st.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", show(p))
	}
	out := &outWriter{w: rd.w}
	n, err := f.WriteTo(out)
	if out.err == nil && err == nil {
		out.err = rd.w.Flush()
	}
	if out.err != nil {
		return fmt.Errorf("writing: %w", out.err)
	}
	if err != nil {
		_ = rd.w.Flush()
		return fmt.Errorf("%s: %w", show(p), explain(err))
	}
	if n < st.Size() {
		return fmt.Errorf("%s: it ended after %d of %d bytes: it was changed while it was read", show(p), n, st.Size())
	}
	rd.files++
	rd.bytes += n
	if act {
		if n != st.Size() {
			return changed(p)
		}
		rd.seen[clean] = true
		rd.done = append(rd.done, source{path: clean, size: st.Size(), mtime: st.ModTime()})
	}
	return nil
}

func changed(p string) error {
	return fmt.Errorf("%s changed while it was read (is it still being written?): no file was deleted or moved", show(p))
}

// target is where afterRead move puts the file at p.
func (rd *reader) target(p string) string { return path.Join(rd.cfg.MoveTo, path.Base(p)) }

// finish deletes or moves the files. It runs after the content of all of
// them was written: the output of a node that fails before its end is
// thrown away, and a file deleted by then would be lost.
//
// For the same reason a failure after the first deletion does not fail the
// node: the files that stay are logged.
func (rd *reader) finish() error {
	for _, s := range rd.done {
		st, err := rd.r.Stat(s.path)
		if err != nil {
			return fmt.Errorf("%s: %w: no file was deleted or moved", show(s.path), explain(err))
		}
		if st.Size() != s.size || !st.ModTime().Equal(s.mtime) {
			return changed(s.path)
		}
	}
	did := "deleted"
	if rd.cfg.AfterRead == afterMove {
		did = "moved"
	}
	n := 0
	for _, s := range rd.done {
		if rd.r.ctx.Err() != nil {
			if n == 0 {
				return context.Cause(rd.r.ctx)
			}
			rd.log("WARNING: not every file that was read was %s: %v", did, context.Cause(rd.r.ctx))
			break
		}
		var err error
		if rd.cfg.AfterRead == afterMove {
			err = rd.r.Rename(s.path, rd.target(s.path))
		} else {
			err = rd.r.Remove(s.path)
		}
		switch {
		case err == nil:
			n++
		case n == 0:
			return fmt.Errorf("%s was read but not %s: %w", show(s.path), did, explain(err))
		default:
			rd.log("WARNING: %s was read but not %s: %v. The node does not fail, since files before it were %s", show(s.path), did, explain(err), did)
		}
	}
	if len(rd.done) > 0 {
		rd.log("%s %d of %d files", did, n, len(rd.done))
	}
	return nil
}

// outWriter keeps the error of w apart from those of the file read.
type outWriter struct {
	w   io.Writer
	err error
}

func (o *outWriter) Write(p []byte) (int, error) {
	n, err := o.w.Write(p)
	if err != nil {
		o.err = err
	}
	return n, err
}
