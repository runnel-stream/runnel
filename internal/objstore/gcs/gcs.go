// Package gcs is an objstore.Store backed by a Google Cloud Storage bucket
// through Google's own client. It exists because GCS's S3-compatible XML
// API ignores If-None-Match: * on upload, so the S3 backend cannot give
// conditional create there; the client's uploads go through the JSON API,
// whose "does not exist" precondition (ifGenerationMatch=0) does.
//
// The adapter sets no time bounds of its own. The coordinator wraps every
// store in objstore.Bounded, which bounds each call (each page of
// ListPages and, through objstore.DirPager, of ListDirs); that is where
// --store-timeout applies. Unlike the S3 backend, nothing bounds a single
// attempt (there is no connect, TLS handshake or response header limit):
// a stalled attempt can use the whole bound of twice --store-timeout of
// its call.
//
// Objects carry no user metadata: GCS keeps every object's CRC-32C
// itself, checks it against the bytes on upload and returns it on read.
package gcs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// bucketTrust is how long a confirmation that the bucket exists is
// trusted before a not-found asks again.
const bucketTrust = 30 * time.Second

// maxPresize bounds the buffer Get allocates from an object's declared size
// alone; a larger object is read by growing.
const maxPresize = 1 << 30

// maxResults is the most entries GCS answers in one listing response, and
// the default page size of both listings.
const maxResults = 1000

// deleteParallel is the most deletes DeleteMany has in flight at once.
const deleteParallel = 16

// Config configures a GCS store.
type Config struct {
	// Bucket is the bucket the store keeps its objects in. New does not
	// create it.
	Bucket string
	// Logf, when set, is told of events worth an operator's attention.
	Logf func(format string, args ...any)
}

// Store is an objstore.Store backed by a GCS bucket. Conditional create
// relies on the JSON API's ifGenerationMatch=0 precondition (verify with
// objstore.Probe).
type Store struct {
	client *storage.Client
	bucket *storage.BucketHandle
	logf   func(format string, args ...any) // Config.Logf

	pageSize int // of both listings; 0 is maxResults (SetPageSize)

	// The client reports a missing bucket's 404 as ErrObjectNotExist, so a
	// not-found from Get, Head or Delete is only believed once the bucket
	// is known to exist (the S3 backend gets NoSuchBucket apart from
	// NoSuchKey). A confirmation is trusted for bucketTrust; concurrent
	// callers past it may each ask once.
	checkBucket func(ctx context.Context) error // bucketListable; a test replaces it
	now         func() time.Time
	mu          sync.Mutex
	confirmed   time.Time // of the last confirmation; zero when none
}

var (
	_ objstore.Store    = (*Store)(nil)
	_ objstore.DirPager = (*Store)(nil)
)

// New returns a store for c.Bucket. opts go to storage.NewClient; with
// none, the client uses Application Default Credentials. It does not
// contact the bucket.
func New(ctx context.Context, c Config, opts ...option.ClientOption) (*Store, error) {
	client, err := storage.NewClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("objstore: gcs client: %w", err)
	}
	b := client.Bucket(c.Bucket)
	return &Store{
		client:      client,
		bucket:      b,
		logf:        c.Logf,
		checkBucket: func(ctx context.Context) error { return bucketListable(ctx, b) },
		now:         time.Now,
	}, nil
}

// Close releases the client's resources.
func (s *Store) Close() error {
	return s.client.Close()
}

// PutIfAbsent writes data in one request with the precondition that no
// object exists under key, and has GCS check crc32c against the bytes.
func (s *Store) PutIfAbsent(ctx context.Context, key string, data []byte, crc32c uint32) error {
	if got := wire.CRC32C(data); got != crc32c {
		return fmt.Errorf("objstore: gcs put %s: crc32c mismatch: data has %08x, expected %08x", key, got, crc32c)
	}
	w := s.bucket.Object(key).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	w.CRC32C = crc32c
	w.SendCRC32C = true
	// A fixed type, so that the client does not sniff the bytes for one.
	w.ContentType = "application/octet-stream"
	// One request for the whole object. Not ChunkSize 0: that sends the
	// object without a buffer, and the client cannot retry it after a
	// transient error. A chunk larger than the object is still one request,
	// and the buffer lets the client retry it (the create is conditional,
	// so the client counts it as idempotent). The writer copies the object
	// into that buffer (len+1, rounded up to a multiple of 256 KiB), so each
	// put in flight holds about twice the object's size in memory, and at
	// least 256 KiB more than the object.
	w.ChunkSize = len(data) + 1
	_, werr := w.Write(data)
	cerr := w.Close()
	err := errors.Join(werr, cerr)
	if err != nil {
		if isPreconditionFailed(err) {
			// A retried create whose first attempt landed (its response
			// lost) also answers 412 and is reported here as ErrExists for
			// the caller's own write. That is deliberate: the S3 backend
			// has the same property through the SDK's retries and the
			// engine lives with it. Do not read the object back to turn
			// this into success: a reader cannot tell our bytes from a
			// concurrent writer's equal ones, and the contract is that
			// exactly one create wins.
			return fmt.Errorf("%w: %s", objstore.ErrExists, key)
		}
		return fmt.Errorf("objstore: gcs put %s: %w", key, err)
	}
	return nil
}

// Get reads the whole object and verifies its bytes against the CRC-32C
// GCS stores for it.
func (s *Store) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	r, err := s.bucket.Object(key).NewReader(ctx)
	if err != nil {
		return nil, 0, s.notFoundOr(ctx, objstore.OpGet, key, err)
	}
	data, err := readBody(r, r.Attrs.Size)
	r.Close()
	if err != nil {
		return nil, 0, fmt.Errorf("objstore: gcs get %s: read body: %w", key, err)
	}
	crc := r.Attrs.CRC32C
	if got := wire.CRC32C(data); got != crc {
		return nil, 0, fmt.Errorf("objstore: gcs get %s: crc32c mismatch: data has %08x, stored %08x", key, got, crc)
	}
	return data, crc, nil
}

// readBody reads a whole object of declared size (negative: unknown) into
// one buffer of that size, as the S3 backend does. A body longer or
// shorter than declared is an error.
func readBody(r io.Reader, size int64) ([]byte, error) {
	if size < 0 || size > maxPresize {
		return io.ReadAll(r)
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, fmt.Errorf("body shorter than its %d bytes: %w", size, err)
	}
	var one [1]byte
	if n, _ := io.ReadFull(r, one[:]); n != 0 {
		return nil, fmt.Errorf("body longer than its %d bytes", size)
	}
	return data, nil
}

// Head returns the object's size and the CRC-32C GCS stores for it.
func (s *Store) Head(ctx context.Context, key string) (int64, uint32, error) {
	attrs, err := s.bucket.Object(key).Attrs(ctx)
	if err != nil {
		return 0, 0, s.notFoundOr(ctx, objstore.OpHead, key, err)
	}
	return attrs.Size, attrs.CRC32C, nil
}

// Delete removes key; GCS answers 404 for a missing key, which is
// success while the bucket exists. The client does not retry an
// unconditional delete, and that is kept: a late retry could delete an
// object created under the key after the first attempt landed.
func (s *Store) Delete(ctx context.Context, key string) error {
	err := s.bucket.Object(key).Delete(ctx)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storage.ErrObjectNotExist):
		return s.bucketExists(ctx, objstore.OpDelete, key)
	default:
		return fmt.Errorf("objstore: gcs delete %s: %w", key, err)
	}
}

// List is ListPages collected.
func (s *Store) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	var out []objstore.ObjectInfo
	err := s.ListPages(ctx, prefix, "", func(page []objstore.ObjectInfo) error {
		out = append(out, page...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListPages hands on each page of the listing of prefix after after as it
// arrives. GCS's StartOffset is inclusive, so the listing starts at after
// and the key after itself is dropped, as is a key equal to the one before
// it (as the core's listings do); a page left empty is not handed on.
func (s *Store) ListPages(ctx context.Context, prefix, after string, fn func(page []objstore.ObjectInfo) error) error {
	q := &storage.Query{Prefix: prefix, StartOffset: after}
	if err := q.SetAttrSelection([]string{"Name", "Size"}); err != nil {
		return fmt.Errorf("objstore: gcs list %s: %w", prefix, err)
	}
	p := iterator.NewPager(s.bucket.Objects(ctx, q), s.size(), "")
	last := after
	for {
		var attrs []*storage.ObjectAttrs
		token, err := p.NextPage(&attrs)
		if err != nil {
			return fmt.Errorf("objstore: gcs list %s: %w", prefix, err)
		}
		var page []objstore.ObjectInfo
		page, last = pageAfter(attrs, last)
		if len(page) > 0 {
			if err := fn(page); err != nil {
				return err
			}
		}
		if token == "" {
			return nil
		}
	}
}

// pageAfter returns the objects of a listing page whose names sort after
// last, the key handed on before them, and the last key it returns (last
// when none).
func pageAfter(attrs []*storage.ObjectAttrs, last string) ([]objstore.ObjectInfo, string) {
	page := make([]objstore.ObjectInfo, 0, len(attrs))
	for _, a := range attrs {
		if a.Name <= last {
			continue
		}
		page = append(page, objstore.ObjectInfo{Key: a.Name, Size: a.Size})
		last = a.Name
	}
	return page, last
}

// ListDirs lists with the delimiter "/" page by page, by ListDirsPage. A
// directory equal to the last one kept is dropped.
func (s *Store) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	for startAfter := ""; ; {
		dirs, next, err := s.ListDirsPage(ctx, prefix, startAfter)
		if err != nil {
			return nil, err
		}
		for _, d := range dirs {
			if n := len(out); n == 0 || out[n-1] != d {
				out = append(out, d)
			}
		}
		if next == "" {
			return out, nil
		}
		startAfter = next
	}
}

// ListDirsPage is one page of the listing of prefix with the delimiter "/"
// from startAfter. It resumes by key and not by page token, so that
// Bounded can fetch each page by a call of its own: after the last entry
// of the page, past every key of a directory when the entry is one.
//
// A page holds the first page-size entries strictly after startAfter, as
// a page of S3's StartAfter does. StartOffset is inclusive, so one entry
// more is asked for (within maxResults, the most one response holds): the
// entry startAfter itself, when it exists, and is dropped.
//
// GCS may answer a response shorter than asked, even empty, with a page
// token. Pager.NextPage follows the token within this call until it holds
// the entries asked for or the token runs out, so such a response does not
// leave the page without an entry past startAfter (pinned by
// TestListDirsFollowsTokenOverShortPages); a page that still does not
// advance is dirsOfPage's error.
func (s *Store) ListDirsPage(ctx context.Context, prefix, startAfter string) ([]string, string, error) {
	q := &storage.Query{Prefix: prefix, Delimiter: "/", StartOffset: startAfter}
	if err := q.SetAttrSelection([]string{"Name"}); err != nil {
		return nil, "", fmt.Errorf("objstore: gcs list dirs %s: %w", prefix, err)
	}
	size := s.size()
	p := iterator.NewPager(s.bucket.Objects(ctx, q), min(size+1, maxResults), "")
	var attrs []*storage.ObjectAttrs
	token, err := p.NextPage(&attrs)
	if err != nil {
		return nil, "", fmt.Errorf("objstore: gcs list dirs %s: %w", prefix, err)
	}
	return dirsOfPage(prefix, startAfter, attrs, size, token != "")
}

// dirsOfPage returns the directories of a page of a listing of prefix with
// the delimiter "/" from startAfter, and the key the next page starts
// after ("" when there is none). attrs are the page's entries: objects
// (Name) and directories (Prefix), in either order; more says that GCS has
// entries after them. Entries at or before startAfter are dropped, and of
// the rest only the first size are kept; any dropped beyond size make
// more. A page with more after it whose next does not advance past
// startAfter is an error, so that a listing cannot loop.
func dirsOfPage(prefix, startAfter string, attrs []*storage.ObjectAttrs, size int, more bool) ([]string, string, error) {
	key := func(a *storage.ObjectAttrs) string {
		if a.Prefix != "" {
			return a.Prefix
		}
		return a.Name
	}
	entries := make([]*storage.ObjectAttrs, 0, len(attrs))
	for _, a := range attrs {
		if key(a) > startAfter {
			entries = append(entries, a)
		}
	}
	// GCS answers the objects and the directories of a response in two
	// lists; together they are a run of the bucket's keys in order.
	slices.SortFunc(entries, func(a, b *storage.ObjectAttrs) int { return strings.Compare(key(a), key(b)) })
	if len(entries) > size {
		entries, more = entries[:size], true
	}
	var dirs []string
	var next string
	for _, e := range entries {
		if d := e.Prefix; d != "" {
			dirs = append(dirs, d[len(prefix):len(d)-1])
			next = max(next, d[:len(d)-1]+"0") // past every key of d, as the core's pastDir
			continue
		}
		next = max(next, e.Name)
	}
	if !more {
		return dirs, "", nil
	}
	if next == "" || next <= startAfter {
		return nil, "", fmt.Errorf("objstore: gcs list dirs %s: truncated page after %q does not advance", prefix, startAfter)
	}
	return dirs, next, nil
}

// SetPageSize sets the page size of both listings to n (for tests); n not
// positive restores maxResults. It is not safe for use concurrent with a
// listing: tests set it between listings.
func (s *Store) SetPageSize(n int) {
	s.pageSize = max(n, 0)
}

// size is the page size of the listings.
func (s *Store) size() int {
	if s.pageSize > 0 {
		return s.pageSize
	}
	return maxResults
}

// DeleteMany deletes keys in groups of objstore.DeleteManyBatch, each key
// by Delete (a missing key is success), at most deleteParallel at a time:
// this client has no batch delete. Through objstore.Bounded, one call of
// DeleteMany shares one bound of twice --store-timeout. Bounded splits
// the keys it is given into groups of at most DeleteManyBatch and passes
// each group here by a call of its own under a deadline of its own, so a
// call through it carries at most DeleteManyBatch keys, and with
// deleteParallel in flight they finish well inside the bound. The first
// error stops the deletes not yet started; the error counts the keys not
// confirmed deleted.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	left := len(keys)
	for start := 0; start < len(keys); start += objstore.DeleteManyBatch {
		n, err := deleteAll(ctx, keys[start:min(start+objstore.DeleteManyBatch, len(keys))], s.Delete)
		left -= n
		if err != nil {
			return fmt.Errorf("objstore: gcs delete many: %d of %d keys left: %w", left, len(keys), err)
		}
	}
	return nil
}

// deleteAll deletes keys by del, at most deleteParallel at a time, and
// returns how many del confirmed. After the first error it starts no
// further delete, waits for those in flight and returns that error.
func deleteAll(ctx context.Context, keys []string, del func(context.Context, string) error) (int, error) {
	sem := make(chan struct{}, deleteParallel)
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		deleted int
		first   error
	)
	failed := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return first != nil
	}
	for _, k := range keys {
		sem <- struct{}{}
		if failed() {
			<-sem
			break
		}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			err := del(ctx, k)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				deleted++
			case first == nil:
				first = err
			}
		}()
	}
	wg.Wait()
	return deleted, first
}

// bucketListable returns nil when b exists, by a listing of at most one
// object: it needs only storage.objects.list, which an object role
// (roles/storage.objectUser) grants, where bucket.Attrs would need
// storage.buckets.get. The client reports a listing's 404 as
// storage.ErrBucketNotExist.
func bucketListable(ctx context.Context, b *storage.BucketHandle) error {
	q := &storage.Query{}
	if err := q.SetAttrSelection([]string{"Name"}); err != nil {
		return err
	}
	it := b.Objects(ctx, q)
	it.PageInfo().MaxSize = 1
	if _, err := it.Next(); err != nil && !errors.Is(err, iterator.Done) {
		return err
	}
	return nil
}

// notFoundOr wraps objstore.ErrNotFound when err says the object does not
// exist and the bucket does, and otherwise names op and key.
func (s *Store) notFoundOr(ctx context.Context, op, key string, err error) error {
	if !errors.Is(err, storage.ErrObjectNotExist) {
		return fmt.Errorf("objstore: gcs %s %s: %w", op, key, err)
	}
	if err := s.bucketExists(ctx, op, key); err != nil {
		return err
	}
	return fmt.Errorf("%w: %s", objstore.ErrNotFound, key)
}

// bucketExists returns nil when the bucket is known to exist: confirmed
// within bucketTrust, or confirmed now. Otherwise it returns the check's
// error (storage.ErrBucketNotExist for a missing bucket, or whatever else
// the check met) naming op and key; a failed check is not cached.
func (s *Store) bucketExists(ctx context.Context, op, key string) error {
	s.mu.Lock()
	fresh := !s.confirmed.IsZero() && s.now().Sub(s.confirmed) < bucketTrust
	s.mu.Unlock()
	if fresh {
		return nil
	}
	if err := s.checkBucket(ctx); err != nil {
		return fmt.Errorf("objstore: gcs %s %s: %w", op, key, err)
	}
	s.mu.Lock()
	s.confirmed = s.now()
	s.mu.Unlock()
	return nil
}

// isPreconditionFailed reports whether err is GCS's answer 412, a failed
// precondition.
func isPreconditionFailed(err error) bool {
	var e *googleapi.Error
	return errors.As(err, &e) && e.Code == http.StatusPreconditionFailed
}
