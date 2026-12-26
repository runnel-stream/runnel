// Package fetch brings a rill's program or project out of a bucket: an
// archive, or every object under a prefix. What it makes stays inside one
// folder and within limits, whatever the archive says.
package fetch

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/bucket"
	"runnel.stream/runnel/rills/internal/mirror"
)

// IsPrefix says whether u is a whole bucket or ends in /.
func IsPrefix(u bucket.URL) bool { return u.Key == "" || strings.HasSuffix(u.Key, "/") }

// ParsePackage reads the config's field that says where a package is.
func ParsePackage(field, url string) (bucket.URL, error) {
	u, err := bucket.Parse(url)
	if err != nil || !IsPrefix(u) && !strings.HasSuffix(u.Key, ".zip") && !strings.HasSuffix(u.Key, ".tar.gz") {
		return bucket.URL{}, fmt.Errorf("config: %s must be a gs:// or s3:// URL of a .zip or .tar.gz, or a prefix ending in /", field)
	}
	return u, CheckKey(field, u, url)
}

// CheckKey refuses a whole bucket and a part of only spaces. Both are most
// likely made of an empty parameter (gs://bucket/{{$.job}}), and a mirror of
// a whole bucket would change what is not the program's.
func CheckKey(field string, u bucket.URL, url string) error {
	if u.Key == "" {
		return fmt.Errorf("config: %s %q is a whole bucket: name a folder in it", field, url)
	}
	for part := range strings.SplitSeq(strings.TrimSuffix(u.Key, "/"), "/") {
		if strings.TrimSpace(part) == "" {
			return fmt.Errorf("config: %s %q has a part that is only spaces", field, url)
		}
	}
	return nil
}

// limits bound what an archive may unpack to.
type limits struct {
	entries int
	bytes   int64
}

// check says whether the objects of a prefix are within the limits.
func (l limits) check(objects []bucket.Object) error {
	if len(objects) > l.entries {
		return fmt.Errorf("more than %d objects", l.entries)
	}
	left := l.bytes
	for _, o := range objects {
		if left -= o.Size; left < 0 {
			return fmt.Errorf("its objects have more than %d bytes", l.bytes)
		}
	}
	return nil
}

// listed is a bucket whose listing was made already: what is fetched is what
// was measured.
type listed struct {
	bucket.Store
	objects []bucket.Object
}

func (l listed) List(context.Context, string) ([]bucket.Object, error) { return l.objects, nil }

// packageLimits are far above any program, and keep a broken or hostile
// archive from filling the node's disk.
var packageLimits = limits{entries: 100_000, bytes: 10 << 30}

// Package makes dir and puts the package at u into it: the content of an
// archive, or every object of a prefix. The archive is in tmp meanwhile.
// agent names the rill in the User-Agent of its requests.
func Package(ctx context.Context, u bucket.URL, region, agent, tmp, dir string) error {
	s, err := bucket.Open(ctx, u, region, agent)
	if err != nil {
		return err
	}
	defer s.Close()
	where := u.Log(u.Key)
	if IsPrefix(u) {
		objects, err := s.List(ctx, u.Key)
		if err != nil {
			return err
		}
		if err := packageLimits.check(objects); err != nil {
			return fmt.Errorf("%s: %w", where, err)
		}
		n, err := mirror.Fetch(ctx, listed{s, objects}, u, dir)
		if err == nil && n == 0 {
			err = fmt.Errorf("%s: no objects", where)
		}
		return err
	}
	f, err := os.CreateTemp(tmp, "package-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	err = download(ctx, s, u.Key, f, packageLimits.bytes)
	if errors.Is(err, errTooLarge) {
		return fmt.Errorf("%s: %w", where, err)
	}
	if err != nil {
		return err
	}
	if err := unpack(ctx, f, u.Key, dir, packageLimits); err != nil {
		return fmt.Errorf("%s: %w", where, err)
	}
	return nil
}

var errTooLarge = errors.New("the archive is larger than")

// download is s.Get for an object of at most max bytes. A larger one is cut
// off soon after that many: its size is not asked for first, since that
// takes a permission more on S3, and the object may be replaced meanwhile.
func download(ctx context.Context, s bucket.Store, key string, f *os.File, max int64) error {
	tooLarge := func() bool {
		fi, err := f.Stat()
		return err == nil && fi.Size() > max
	}
	get, cancel := context.WithCancel(ctx)
	defer cancel()
	watched := make(chan struct{})
	cut := false
	go func() {
		defer close(watched)
		t := time.NewTicker(50 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-get.Done():
				return
			case <-t.C:
				if tooLarge() {
					cut = true
					cancel()
					return
				}
			}
		}
	}()
	err := s.Get(get, key, f)
	cancel()
	<-watched
	if cut || err == nil && tooLarge() {
		return fmt.Errorf("%w %d bytes", errTooLarge, max)
	}
	return err
}

// unpack makes dir and unpacks f into it, a .zip or .tar.gz by its name.
// Only files and folders inside dir are made: anything else in the archive
// is an error.
func unpack(ctx context.Context, f *os.File, name, dir string, max limits) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir) // no name leads out of it
	if err != nil {
		return err
	}
	defer root.Close()
	u := &unpacker{ctx: ctx, root: root, max: max}
	if strings.HasSuffix(name, ".zip") {
		return u.zip(f)
	}
	return u.tar(f)
}

type unpacker struct {
	ctx     context.Context
	root    *os.Root
	max     limits
	entries int
	bytes   int64
}

func (u *unpacker) zip(f *os.File) error {
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	// This reads the names of all entries into memory before their number is
	// checked. What bounds it is the most that download lets through.
	z, err := zip.NewReader(f, fi.Size())
	if err != nil {
		return err
	}
	for _, e := range z.File {
		if err := u.add(e.Name, e.Mode(), e.Open); err != nil {
			return err
		}
	}
	return nil
}

func (u *unpacker) tar(f *os.File) error {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	gz, err := gzip.NewReader(ctxReader{u.ctx, f})
	if err != nil {
		return notArchive(err)
	}
	for t := tar.NewReader(gz); ; {
		h, err := t.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return notArchive(err)
		}
		mode := fs.ModeIrregular // links, devices and pipes
		switch h.Typeflag {
		case tar.TypeXGlobalHeader: // git archive's, not a file
			continue
		case tar.TypeReg, tar.TypeGNUSparse:
			mode = fs.FileMode(h.Mode).Perm()
		case tar.TypeDir:
			mode = fs.ModeDir
		}
		if err := u.add(h.Name, mode, func() (io.ReadCloser, error) { return io.NopCloser(t), nil }); err != nil {
			return err
		}
	}
	// What is left is padding; its end has the checksum of everything.
	if _, err := io.CopyN(io.Discard, gz, 1<<20); err != nil && err != io.EOF {
		return notArchive(err)
	}
	return nil
}

func notArchive(err error) error {
	if err == io.EOF {
		err = io.ErrUnexpectedEOF // EOF alone tells nothing
	}
	return fmt.Errorf("reading the archive: %w", err)
}

// add makes one entry of the archive.
func (u *unpacker) add(name string, mode fs.FileMode, open func() (io.ReadCloser, error)) error {
	if err := u.ctx.Err(); err != nil {
		return err
	}
	if u.entries++; u.entries > u.max.entries {
		return fmt.Errorf("the archive has more than %d entries", u.max.entries)
	}
	if err := u.make(name, mode, open); err != nil {
		return fmt.Errorf("%q: %w", name, err)
	}
	return nil
}

func (u *unpacker) make(name string, mode fs.FileMode, open func() (io.ReadCloser, error)) error {
	isDir := mode.Type() == fs.ModeDir
	rel := strings.TrimPrefix(name, "./")
	if isDir && (rel == "" || rel == ".") {
		return nil // the archive's own top
	}
	if !filepath.IsLocal(rel) || slices.Contains(strings.Split(rel, "/"), "..") {
		return errors.New("its name leads out of the package")
	}
	rel = path.Clean(rel)
	switch {
	case isDir:
		return u.root.MkdirAll(rel, 0o755)
	case !mode.IsRegular():
		return errors.New("it is neither a file nor a folder")
	}
	if err := u.root.MkdirAll(path.Dir(rel), 0o755); err != nil {
		return err
	}
	perm := fs.FileMode(0o644)
	if mode&0o111 != 0 {
		perm = 0o755
	}
	r, err := open()
	if err != nil {
		return err
	}
	defer r.Close()
	f, err := u.root.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	// An earlier entry of this name may have made the file, with its mode.
	if err := f.Chmod(perm); err != nil {
		f.Close()
		return err
	}
	// One byte more than allowed tells too much from just enough.
	n, err := io.Copy(f, io.LimitReader(ctxReader{u.ctx, r}, u.max.bytes-u.bytes+1))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if u.bytes += n; u.bytes > u.max.bytes {
		return fmt.Errorf("the archive unpacks to more than %d bytes", u.max.bytes)
	}
	return nil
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
