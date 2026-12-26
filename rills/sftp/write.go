package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"

	"github.com/pkg/sftp"
)

// chunkSize is how much of the input is held and sent at a time. The
// library sends a chunk in packets, many at once.
const chunkSize = 4 << 20

// posixRename is OpenSSH's extension that renames over a file.
const posixRename = "posix-rename@openssh.com"

// upload writes the input to one remote file.
type upload struct {
	r    *remote
	cfg  *config
	log  func(string, ...any)
	temp string // the file's name until it is whole

	bytes int64
	// keep is set when the temporary file must stay: it is the only copy.
	keep bool
}

func write(r *remote, cfg *config, log func(string, ...any), stdin io.Reader) error {
	target := path.Clean(cfg.Path)
	where := show(target)
	if st, err := r.Stat(target); err == nil && st.IsDir() {
		return fmt.Errorf("writing %s: it is a directory", where)
	}
	dir := path.Dir(target)
	if cfg.CreateDirs {
		if err := r.MkdirAll(dir); err != nil {
			return fmt.Errorf("making the directory %s: %w", show(dir), explain(err))
		}
	}
	u := &upload{r: r, cfg: cfg, log: log, temp: tempName(target)}
	f, err := r.OpenFile(u.temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("writing %s: the directory %s does not exist (createDirs makes it)", where, show(dir))
	}
	if err != nil {
		// The server may have made the file before the connection broke.
		if errors.Is(explain(err), errLost) {
			u.stays(errLost)
		}
		return fmt.Errorf("writing %s: making the temporary file %s: %w", where, show(u.temp), explain(err))
	}
	err = u.fill(f, stdin)
	if cerr := f.Close(); err == nil && cerr != nil {
		err = explain(cerr)
	}
	if err == nil {
		err = u.publish(target)
	}
	if err == nil {
		log("wrote %d bytes to %s", u.bytes, where)
		return nil
	}
	if !u.keep {
		if rerr := r.Remove(u.temp); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			u.stays(explain(rerr))
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		log("stopped before the end of the input: %s not written", where)
	case context.Cause(r.ctx) == context.Canceled:
		log("stopped while writing %s: %v", where, err)
	}
	return fmt.Errorf("writing %s: %w", where, err)
}

func (u *upload) stays(why error) {
	u.log("the temporary file %s may stay on the server: %v. Remove it by hand", show(u.temp), why)
}

// tempName is a new name in target's directory. A long name is cut, since
// most servers take at most 255 bytes.
func tempName(target string) string {
	var b [8]byte
	_, _ = rand.Read(b[:]) // it never fails
	name := path.Base(target)
	if len(name) > 200 {
		name = name[:200]
	}
	return path.Join(path.Dir(target), "."+name+".runnel-tmp-"+hex.EncodeToString(b[:]))
}

// fill copies the input to f.
func (u *upload) fill(f *sftp.File, stdin io.Reader) error {
	if u.cfg.FileMode != "" {
		// Before the content is there for others to read.
		if err := f.Chmod(u.cfg.perm); err != nil {
			return fmt.Errorf("setting fileMode: %w", explain(err))
		}
	}
	in := &input{ctx: u.r.ctx, r: stdin}
	buf := make([]byte, chunkSize)
	for {
		n, err := io.ReadFull(in, buf)
		end := err == io.EOF || err == io.ErrUnexpectedEOF
		if err != nil && !end {
			if u.r.ctx.Err() != nil {
				return context.Cause(u.r.ctx)
			}
			return fmt.Errorf("reading the input: %w", err)
		}
		if n > 0 {
			if _, err := f.Write(buf[:n]); err != nil {
				return explain(err)
			}
			u.bytes += int64(n)
		}
		if end {
			return nil
		}
	}
}

// publish gives the whole temporary file its name.
func (u *upload) publish(target string) error {
	if u.r.ctx.Err() != nil {
		return context.Cause(u.r.ctx)
	}
	if st, err := u.r.Stat(u.temp); err == nil && st.Size() != u.bytes {
		return fmt.Errorf("the server kept %d of %d bytes", st.Size(), u.bytes)
	}
	if _, ok := u.r.HasExtension(posixRename); ok {
		return u.renamed(u.r.PosixRename(u.temp, target))
	}
	// Without the extension a rename does not replace a file.
	removed := false
	if _, err := u.r.Lstat(target); err == nil {
		if err := u.r.Remove(target); err != nil {
			return fmt.Errorf("removing the earlier file: %w", explain(err))
		}
		removed = true
	}
	err := u.r.Rename(u.temp, target)
	if err != nil && removed {
		u.keep = true
		return fmt.Errorf("the earlier file was removed, and renaming failed: %w; the new content is whole in %s", explain(err), show(u.temp))
	}
	return u.renamed(err)
}

func (u *upload) renamed(err error) error {
	if err == nil {
		return nil
	}
	if err = explain(err); errors.Is(err, errLost) {
		return fmt.Errorf("%w while the temporary file was renamed: the file may have been written, whole", err)
	}
	return fmt.Errorf("renaming the temporary file: %w", err)
}
