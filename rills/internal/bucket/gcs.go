package bucket

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"

	"runnel.stream/runnel/rills/internal/gcsx"
)

type gcsStore struct {
	client *storage.Client
	at     URL

	mu          sync.Mutex
	generations map[string]int64 // of the objects read and written, by key
}

// newClient makes the client (tests see that it is not called).
var newClient = gcsx.NewClient

func openGCS(ctx context.Context, u URL, agent string) (Store, error) {
	if !gcsx.Configured() {
		return nil, gcsx.ErrNoCredentials
	}
	client, err := newClient(ctx, agent)
	if err != nil {
		return nil, errors.New(gcsx.Explain(err))
	}
	return &gcsStore{client: client, at: u, generations: map[string]int64{}}, nil
}

func (s *gcsStore) Close() error { return s.client.Close() }

func (s *gcsStore) object(key string) *storage.ObjectHandle {
	return s.client.Bucket(s.at.Bucket).Object(key)
}

func (s *gcsStore) named(ctx context.Context, key string, err error) error {
	return named(ctx, s.at.Log(key), err, gcsx.Explain)
}

// saw notes the generation of key this Store read or wrote, 0 for none.
func (s *gcsStore) saw(key string, generation int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if generation == 0 {
		delete(s.generations, key)
		return
	}
	s.generations[key] = generation
}

// listPage is the most objects GCS lists in one answer.
const listPage = 1000

func (s *gcsStore) List(ctx context.Context, prefix string) ([]Object, error) {
	q := &storage.Query{Prefix: prefix}
	if err := q.SetAttrSelection([]string{"Name", "Size", "Created"}); err != nil {
		return nil, s.named(ctx, prefix, err)
	}
	var all []Object // with Created: a new storage class changes Updated
	for token := ""; ; {
		var page []*storage.ObjectAttrs
		var next string
		err := retry(ctx, stall, gcsx.Passing, func(w *watch) (err error) {
			page = nil
			// An iterator that failed stays failed: each attempt has its own.
			next, err = iterator.NewPager(s.client.Bucket(s.at.Bucket).Objects(w, q), listPage, token).NextPage(&page)
			return err
		})
		if err != nil {
			return nil, s.named(ctx, prefix, err)
		}
		for _, o := range page {
			all = append(all, Object{o.Name, o.Size, o.Created})
		}
		if next == "" {
			return sorted(all), nil
		}
		token = next
	}
}

func (s *gcsStore) Get(ctx context.Context, key string, f *os.File) error {
	// The bytes as they are stored: GCS would unpack an object that says it
	// is gzip.
	o := s.object(key).ReadCompressed(true)
	var generation int64
	err := retry(ctx, stall, gcsx.Passing, func(w *watch) error {
		return gcsx.Read(w, o, func(r io.Reader) error {
			if sr, ok := r.(*storage.Reader); ok {
				generation = sr.Attrs.Generation
			}
			return write(f, w.reader(r))
		})
	})
	if errors.Is(err, storage.ErrObjectNotExist) && ctx.Err() == nil {
		return fmt.Errorf("%s: %w", s.at.Log(key), notExist{gcsx.Explain(err)})
	}
	if err == nil {
		s.saw(key, generation)
	}
	return s.named(ctx, key, err)
}

func (s *gcsStore) Delete(ctx context.Context, key string) error {
	o := s.object(key)
	s.mu.Lock()
	if g := s.generations[key]; g != 0 {
		o = o.If(storage.Conditions{GenerationMatch: g})
	}
	s.mu.Unlock()
	err := retry(ctx, stall, gcsx.Passing, func(w *watch) error { return o.Delete(w) })
	var answer *googleapi.Error
	switch {
	case err == nil || errors.Is(err, storage.ErrObjectNotExist):
		s.saw(key, 0)
		return nil
	case errors.As(err, &answer) && answer.Code == http.StatusPreconditionFailed:
		return fmt.Errorf("%s: %w", s.at.Log(key), ErrReplaced)
	}
	return s.named(ctx, key, err)
}

func (s *gcsStore) Put(ctx context.Context, key string, r io.ReaderAt, size int64, check func() error) error {
	c := &checked{check: check}
	send := s.request
	if size > partSize {
		send = s.chunks
	}
	err := send(ctx, key, r, size, c)
	if c.err != nil {
		return c.err
	}
	return s.named(ctx, key, err)
}

// request writes an object in one request.
func (s *gcsStore) request(ctx context.Context, key string, r io.ReaderAt, size int64, c *checked) error {
	buf := make([]byte, size)
	if err := fill(buf, r, 0); err != nil {
		return err
	}
	if err := c.run(); err != nil {
		return err
	}
	return retry(ctx, stall, gcsx.Passing, func(w *watch) error {
		o := s.object(key).NewWriter(w)
		o.ContentType = contentType
		o.ChunkSize = 0
		// GCS refuses content that is not this.
		o.CRC32C, o.SendCRC32C = crc32.Checksum(buf, crc32.MakeTable(crc32.Castagnoli)), true
		for rest := buf; len(rest) > 0; {
			n, err := o.Write(rest[:min(len(rest), 64<<10)])
			if err != nil {
				return err
			}
			w.moved()
			rest = rest[n:]
		}
		return s.finish(key, o)
	})
}

// chunks writes an object in a resumable upload, which makes it with its
// last chunk. An upload that is not closed never sends that one: whatever
// fails before is left at that, and the end of the attempt's context ends
// the writer.
//
// The library repeats a chunk by itself, for twice stall; only an upload
// that failed without that is made again, from its beginning.
func (s *gcsStore) chunks(ctx context.Context, key string, r io.ReaderAt, size int64, c *checked) error {
	var progress atomic.Int64 // when the last chunk was through
	again := func(err error) bool {
		return c.err == nil && !isStalled(err) && gcsx.Passing(err) && time.Since(time.Unix(0, progress.Load())) < stall
	}
	// The library watches each chunk; what is watched here is the request
	// that starts the upload, too, so the limit is above that of a chunk.
	return retry(ctx, 4*stall, again, func(w *watch) (err error) {
		defer func() {
			if errors.Is(err, context.DeadlineExceeded) && w.Err() == nil {
				err = stalled{stall} // a chunk's time was up
			}
		}()
		progress.Store(time.Now().UnixNano())
		o := s.object(key).NewWriter(w)
		o.ContentType = contentType
		o.ChunkSize = int(partSize)
		o.ChunkTransferTimeout = stall
		o.ChunkRetryDeadline = 2 * stall
		o.ProgressFunc = func(int64) { progress.Store(time.Now().UnixNano()) }
		buf := make([]byte, 256<<10)
		for off := int64(0); off < size; off += int64(len(buf)) {
			buf = buf[:min(int64(len(buf)), size-off)]
			if err := fill(buf, r, off); err != nil {
				return err
			}
			if _, err := o.Write(buf); err != nil {
				return err
			}
			w.moved()
		}
		if err := c.run(); err != nil {
			return err
		}
		if err := w.Err(); err != nil {
			return err
		}
		return s.finish(key, o)
	})
}

// finish makes the object of w.
func (s *gcsStore) finish(key string, w *storage.Writer) error {
	if err := w.Close(); err != nil {
		return err
	}
	s.saw(key, w.Attrs().Generation)
	return nil
}
