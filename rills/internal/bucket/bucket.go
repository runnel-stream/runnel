// Package bucket reads and writes whole objects of Google Cloud Storage and
// Amazon S3 through one small interface, for the rills that keep files in a
// bucket. An object is made whole or not at all.
//
// The clients act as the node's own credential and never as the machine the
// node runs on.
//
// A request that fails for a passing reason is made 3 times. There is one
// exception: a GCS object of more than one part (16 MiB) is sent by the Google
// library in chunks, and that repeats a chunk by itself, with pauses of its
// own, for up to 4 minutes; an upload that fails after that is not made again.
//
// Delete removes, on GCS, only the version of an object that this Store last
// read or wrote, if it did either: what another writer has put there since
// stays. S3 is not asked for the version, so there the object goes whoever
// wrote it.
package bucket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/s3x"
)

// URL is an object or a prefix.
type URL struct{ Scheme, Bucket, Key string }

// Parse splits gs://bucket/key or s3://bucket/key. The key is what follows
// the bucket's slash, as it is, and may be empty. A key with an empty part,
// or one that is . or .., is refused: it is most likely made of an empty
// parameter.
func Parse(s string) (URL, error) {
	scheme, rest, _ := strings.Cut(s, "://")
	bucket, key, slash := strings.Cut(rest, "/")
	if scheme != "gs" && scheme != "s3" || bucket == "" || !slash || !utf8.ValidString(s) {
		return URL{}, fmt.Errorf("%q is not gs://bucket/key or s3://bucket/key", s)
	}
	if key != "" {
		for part := range strings.SplitSeq(strings.TrimSuffix(key, "/"), "/") {
			if part == "" || part == "." || part == ".." {
				return URL{}, fmt.Errorf("%q has a part that is empty, . or ..", s)
			}
		}
	}
	if scheme == "s3" && (strings.HasSuffix(bucket, "--x-s3") || strings.HasSuffix(bucket, "--xa-s3")) {
		return URL{}, fmt.Errorf("%q: S3 directory buckets are not supported", s)
	}
	return URL{scheme, bucket, key}, nil
}

// Log is the URL of key in u's bucket, for messages.
func (u URL) Log(key string) string {
	if u.Scheme == "s3" {
		return s3x.LogURL(u.Bucket, key)
	}
	return gcsx.LogURL(u.Bucket, key)
}

// Object is an object of a listing.
type Object struct {
	Key     string
	Size    int64
	Updated time.Time // when it was written; S3 tells whole seconds
}

// ErrChanged is Put's error for content shorter than its size, and what a
// check returns for a file that changed.
var ErrChanged = errors.New("changed while it was being read")

// ErrNotExist is in Get's error for an object that is not there.
var ErrNotExist = errors.New("no such object")

// ErrReplaced is in Delete's error, on GCS only, for an object that another
// writer has replaced since this Store read or wrote it. It stays.
var ErrReplaced = errors.New("another writer has replaced it")

// Store is one bucket. It is safe for use by several goroutines. Errors name
// the object and the reason, in words that are safe to log; when ctx ended
// they wrap its error. Passing failures are tried 3 times.
type Store interface {
	List(ctx context.Context, prefix string) ([]Object, error) // in key order
	Get(ctx context.Context, key string, f *os.File) error     // f holds the whole object, or an error
	// Put writes size bytes of r. check runs after the last byte was read
	// and before the object is made: its error is returned as it is, and
	// nothing is written. When content of more than one part has to be sent
	// all over again, it is read, and checked, again.
	Put(ctx context.Context, key string, r io.ReaderAt, size int64, check func() error) error
	// Delete removes an object; one already gone is no error. See the
	// package's comment for one that was replaced.
	Delete(ctx context.Context, key string) error
	Close() error
}

// Open returns the bucket of u. region is for S3, "" takes AWS_REGION or
// AWS_DEFAULT_REGION; agent names the program in the User-Agent. It fails
// when the environment names no credential of the node's.
func Open(ctx context.Context, u URL, region, agent string) (Store, error) {
	var s Store
	var err error
	switch u.Scheme {
	case "gs":
		s, err = openGCS(ctx, u, agent)
	case "s3":
		s, err = openS3(ctx, u, region, agent)
	default:
		err = fmt.Errorf("no such kind of bucket: %q", u.Scheme)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", u.Log(u.Key), err)
	}
	return s, nil
}

// Tests make both small.
var (
	// partSize is the most content sent as one request, and held in memory
	// for it. A multiple of 256 KiB, as GCS wants of its chunks.
	partSize int64 = 16 << 20
	// stall is how long a request may go without sending or getting a byte.
	// Then it is cancelled and counts as a passing failure: a connection
	// that died without a word would otherwise hold its caller for good.
	stall = 2 * time.Minute
)

// maxParts is S3's limit.
const maxParts = 10000

// partFor is the size of the parts of size bytes.
func partFor(size int64) int64 {
	return max(partSize, (size+maxParts-1)/maxParts)
}

const contentType = "application/octet-stream"

// stalled is the failure of a request that sent and got nothing for so long.
type stalled struct{ after time.Duration }

func (s stalled) Error() string { return fmt.Sprintf("no byte sent or received for %v", s.after) }

// Temporary makes it a passing failure.
func (stalled) Temporary() bool { return true }

func isStalled(err error) bool {
	var s stalled
	return errors.As(err, &s)
}

// watch is the context of one attempt, which ends when nothing moved for
// its limit.
type watch struct {
	context.Context
	cancel context.CancelCauseFunc
	limit  time.Duration
	timer  *time.Timer
}

// moved tells the watch that the transfer goes on.
func (w *watch) moved() { w.timer.Reset(w.limit) }

// reader is r, whose every read moves the watch.
func (w *watch) reader(r io.Reader) io.Reader { return movingReader{r, w} }

type movingReader struct {
	r io.Reader
	w *watch
}

func (m movingReader) Read(p []byte) (int, error) {
	n, err := m.r.Read(p)
	if n > 0 {
		m.w.moved()
	}
	return n, err
}

// retry makes an attempt of f, and up to two more while again says that its
// failure may pass. An attempt that nothing moves for limit is cut off.
func retry(ctx context.Context, limit time.Duration, again func(error) bool, f func(*watch) error) error {
	var last error
	_ = gcsx.Retry(ctx, func() error {
		c, cancel := context.WithCancelCause(ctx)
		w := &watch{Context: c, cancel: cancel, limit: limit}
		w.timer = time.AfterFunc(limit, func() { cancel(stalled{limit}) })
		last = f(w)
		w.timer.Stop()
		if cause := context.Cause(c); last != nil && isStalled(cause) {
			last = cause
		}
		cancel(nil)
		if last != nil && again(last) {
			return stalled{} // any passing failure
		}
		return nil
	})
	return last
}

// fill reads len(buf) bytes of r from off on.
func fill(buf []byte, r io.ReaderAt, off int64) error {
	n, err := r.ReadAt(buf, off)
	switch {
	case n == len(buf):
		return nil
	case err == io.EOF:
		return ErrChanged
	}
	return localError{err}
}

// localError is the failure of a file here, not of the bucket.
type localError struct{ error }

func (e localError) Unwrap() error { return e.error }

// write copies r to f, which holds nothing else then. Its error is a
// readError when r failed.
func write(f *os.File, r io.Reader) error {
	if err := f.Truncate(0); err != nil {
		return localError{err}
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return localError{err}
	}
	src := &failingReader{r: r}
	_, err := io.Copy(f, src)
	switch {
	case err == nil:
		return nil
	case src.err != nil:
		return readError{err}
	}
	return localError{err}
}

type failingReader struct {
	r   io.Reader
	err error
}

func (r *failingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

// readError is the failure of an answer's content.
type readError struct{ error }

func (e readError) Unwrap() error { return e.error }

// named is err in the words of explain, with the object's URL.
func named(ctx context.Context, url string, err error, explain func(error) string) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return fmt.Errorf("%s: %w", url, ctx.Err())
	case errors.Is(err, ErrChanged):
		return ErrChanged
	}
	var local localError
	if errors.As(err, &local) {
		cause := local.error
		var pe *fs.PathError
		if errors.As(cause, &pe) {
			cause = pe.Err // the path may break the log line
		}
		return fmt.Errorf("%s: the local file: %w", url, cause)
	}
	return fmt.Errorf("%s: %s", url, explain(err))
}

// notExist is err for an object that is not there, in words.
type notExist struct{ words string }

func (e notExist) Error() string { return e.words }

func (notExist) Is(target error) bool { return target == ErrNotExist }

// checked is a check that remembers its error.
type checked struct {
	check func() error
	err   error
}

func (c *checked) run() error {
	c.err = c.check()
	return c.err
}

// sorted is objects in key order, which both clouds give already.
func sorted(objects []Object) []Object {
	slices.SortFunc(objects, func(a, b Object) int { return strings.Compare(a.Key, b.Key) })
	return objects
}
