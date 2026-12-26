// Package objstore is Runnel's only gateway to object storage. Every write is a
// conditional create: an object, once written, is never replaced.
package objstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"runnel.stream/runnel/internal/wire"
)

var (
	// ErrExists is returned by PutIfAbsent when the key is already present.
	ErrExists = errors.New("objstore: object already exists")
	// ErrNotFound is returned when the key is absent.
	ErrNotFound = errors.New("objstore: object not found")
	// ErrNoConditionalCreate is returned by Probe when the store accepts a
	// second create of the same key.
	ErrNoConditionalCreate = errors.New("objstore: store does not enforce create-only-if-absent")
	// ErrTimeout is wrapped by the error of a call that ran out of its
	// time bound (Bounded, S3Config.Timeout).
	ErrTimeout = errors.New("objstore: call exceeded its time bound")
)

// The operations of a Store, as Observer, Mem.Stall and Mem.Calls name
// them.
const (
	OpPut    = "put"
	OpGet    = "get"
	OpHead   = "head"
	OpList   = "list"
	OpDelete = "delete"
	// OpDeleteMany is one request of a DeleteMany, however many keys it
	// carries (at most DeleteManyBatch).
	OpDeleteMany = "delete_many"
)

// DeleteManyBatch is the most keys one request of a DeleteMany carries
// (the limit of S3 DeleteObjects).
const DeleteManyBatch = 1000

// errNoBatchDelete is returned, wrapped, by deleteGroup of a store that
// has just learnt that it deletes one key per request; nothing of the
// group was deleted.
var errNoBatchDelete = errors.New("objstore: store has no batch deletion")

// ObjectInfo describes a stored object.
type ObjectInfo struct {
	Key  string
	Size int64
}

// Store is an object store with create-only-if-absent writes and CRC32C
// integrity on every object.
type Store interface {
	// PutIfAbsent stores data under key unless key exists (ErrExists).
	// crc32c must be the CRC-32C of data.
	PutIfAbsent(ctx context.Context, key string, data []byte, crc32c uint32) error
	// Get returns the object and its CRC-32C after verifying it; ErrNotFound
	// if absent.
	Get(ctx context.Context, key string) (data []byte, crc32c uint32, err error)
	// Head returns the size and stored CRC-32C; ErrNotFound if absent.
	Head(ctx context.Context, key string) (size int64, crc32c uint32, err error)
	// Keys must not use an object's key as a directory (x and x/…): MinIO
	// hides the latter from listings, so a deletion driven by a listing
	// would leave it behind.
	//
	// What the engine assumes of a listing (List, ListPages, ListDirs), and
	// every deletion rule rests on: a listing never omits a key that exists
	// when it is taken, and shows every key written before it began (strong
	// list-after-write consistency, as S3 gives and MinIO claims). Two
	// listings taken one after the other are ordered: what the first shows
	// was written before the second began. A listing may show a key twice
	// (MinIO does while keys around it change); the S3 client drops the
	// repeat and the readers tolerate it. An omission is not tolerated: a
	// decision taken from a listing that missed an existing key (a
	// checkpoint, an attempt record, a trim marker, a cut) could delete what
	// a live run still needs.
	//
	// List returns every object whose key starts with prefix, sorted by key.
	List(ctx context.Context, prefix string) ([]ObjectInfo, error)
	// ListPages calls fn with consecutive pages of the objects whose key
	// starts with prefix and is greater than after ("" for all), in key
	// order. A page is never empty. fn's error stops the listing and is
	// returned.
	ListPages(ctx context.Context, prefix, after string, fn func(page []ObjectInfo) error) error
	// Delete removes key. A missing key is not an error.
	Delete(ctx context.Context, key string) error
	// ListDirs returns the distinct next path elements under prefix (the
	// part of a key after prefix up to its next "/"), in key order, without
	// the trailing slash. Objects directly under prefix are not returned.
	ListDirs(ctx context.Context, prefix string) ([]string, error)
	// DeleteMany removes keys. Every key is gone when it returns nil; a
	// missing key is not an error. On error some keys may be deleted.
	DeleteMany(ctx context.Context, keys []string) error
}

// DirPager is a Store that lists directories one page per call, so that
// the wrappers can bound and observe a ListDirs page by page. startAfter
// is a key ("" for the start); next is where the following page starts,
// "" after the last page. A page may hold no directory and still have a
// next. An adapter outside this package implements it so that Bounded and
// Observed bound and observe its directory listing page by page.
type DirPager interface {
	ListDirsPage(ctx context.Context, prefix, startAfter string) (dirs []string, next string, err error)
}

// dirsPage lists one page of directories of s: by its DirPager, or, for a
// Store without one, the whole ListDirs as a single page.
func dirsPage(ctx context.Context, s Store, prefix, startAfter string) ([]string, string, error) {
	if p, ok := s.(DirPager); ok {
		return p.ListDirsPage(ctx, prefix, startAfter)
	}
	dirs, err := s.ListDirs(ctx, prefix)
	return dirs, "", err
}

// listDirs is ListDirs over page, which lists one page. A directory equal
// to the one before it, in the same page or the page before, is dropped
// (see onceEach).
func listDirs(ctx context.Context, prefix string, page func(ctx context.Context, prefix, startAfter string) ([]string, string, error)) ([]string, error) {
	var out []string
	for startAfter := ""; ; {
		dirs, next, err := page(ctx, prefix, startAfter)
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

// onceEach wraps fn, the consumer of a listing's pages that begins after
// after, so that it never sees a key twice: a key equal to the one before
// it, in the same page or as the first of the next, is dropped, and a page
// left empty is not passed on. A store may list a key twice while keys
// around it are created and deleted (the MinIO this project tests against
// does, inside one ListObjectsV2 response); readers that decide from a
// listing take every key once.
func onceEach(after string, fn func(page []ObjectInfo) error) func(page []ObjectInfo) error {
	last := after
	return func(page []ObjectInfo) error {
		kept := page[:0:0]
		for _, o := range page {
			if o.Key == last {
				continue
			}
			kept = append(kept, o)
			last = o.Key
		}
		if len(kept) == 0 {
			return nil
		}
		return fn(kept)
	}
}

// pastDir returns the key after which a listing resumes so as to skip
// every key under the common prefix dir (which ends in "/") and nothing
// else: dir with its slash replaced by '0', the byte after '/'. Every key
// between dir and it starts with dir; the only key it skips besides those
// is itself, which has no "/" after the parent prefix and so is no
// directory.
func pastDir(dir string) string {
	return dir[:len(dir)-1] + "0"
}

// splitDir returns, for key under prefix, the common prefix of its
// directory (prefix, the element, "/") and true, or false when key lies
// directly under prefix.
func splitDir(prefix, key string) (string, bool) {
	rest := key[len(prefix):]
	i := strings.IndexByte(rest, '/')
	if i < 0 {
		return "", false
	}
	return key[:len(prefix)+i+1], true
}

// dirName is the element of the common prefix dir under prefix.
func dirName(prefix, dir string) string {
	return dir[len(prefix) : len(dir)-1]
}

// batches splits keys into groups of at most DeleteManyBatch.
func batches(keys []string) [][]string {
	var out [][]string
	for len(keys) > DeleteManyBatch {
		out = append(out, keys[:DeleteManyBatch:DeleteManyBatch])
		keys = keys[DeleteManyBatch:]
	}
	if len(keys) > 0 {
		out = append(out, keys)
	}
	return out
}

// listAll is List over ListPages.
func listAll(ctx context.Context, s Store, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	err := s.ListPages(ctx, prefix, "", func(page []ObjectInfo) error {
		out = append(out, page...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// checkCRC returns an error unless crc32c is the CRC-32C of data.
func checkCRC(key string, data []byte, crc32c uint32) error {
	if got := wire.CRC32C(data); got != crc32c {
		return fmt.Errorf("objstore: %s: crc32c mismatch: data has %08x, expected %08x", key, got, crc32c)
	}
	return nil
}

// Probe verifies that s enforces conditional create by writing a fresh object
// under prefix twice. It returns ErrNoConditionalCreate if the second write
// succeeds. The probe object is deleted afterwards.
func Probe(ctx context.Context, s Store, prefix string) (err error) {
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return fmt.Errorf("objstore: probe key: %w", err)
	}
	key := prefix + "probe-" + hex.EncodeToString(suffix[:])
	data := []byte("probe")
	crc := wire.CRC32C(data)

	if err := s.PutIfAbsent(ctx, key, data, crc); err != nil {
		return fmt.Errorf("objstore: probe first write: %w", err)
	}
	defer func() {
		if derr := s.Delete(ctx, key); derr != nil && err == nil {
			err = fmt.Errorf("objstore: probe cleanup: %w", derr)
		}
	}()

	switch err := s.PutIfAbsent(ctx, key, data, crc); {
	case errors.Is(err, ErrExists):
		return nil
	case err == nil:
		return ErrNoConditionalCreate
	default:
		return fmt.Errorf("objstore: probe second write: %w", err)
	}
}

// singleDeleter is a Store that may delete one key per request (S3 on a
// store without DeleteObjects), so that the wrappers bound and observe
// each such delete on its own and not a thousand of them as one request.
// Bounded and Observed implement it by asking the store they wrap.
type singleDeleter interface {
	// singly reports whether the store is known to delete one key per
	// request.
	singly() bool
	// deleteGroup deletes at most DeleteManyBatch keys in one request,
	// or returns an error wrapping errNoBatchDelete, having deleted
	// nothing, when the store turns out to delete one key per request.
	deleteGroup(ctx context.Context, keys []string) error
}

// deleteGroupOf is one request of a DeleteMany of at most DeleteManyBatch
// keys on s.
func deleteGroupOf(ctx context.Context, s Store, keys []string) error {
	if d, ok := s.(singleDeleter); ok {
		return d.deleteGroup(ctx, keys)
	}
	return s.DeleteMany(ctx, keys)
}

// deleteGroups is DeleteMany over inner: each group of at most
// DeleteManyBatch keys by group (one request), or, when inner deletes one
// key per request, key by key by del. Keys deleted before an error stay
// deleted; the error says how many keys remain.
func deleteGroups(ctx context.Context, inner Store, keys []string, group func(context.Context, []string) error, del func(context.Context, string) error) error {
	sd, _ := inner.(singleDeleter)
	done := 0
	for _, g := range batches(keys) {
		var err error
		if sd == nil || !sd.singly() {
			err = group(ctx, g)
			if err == nil {
				done += len(g)
				continue
			}
			if !errors.Is(err, errNoBatchDelete) {
				return err
			}
		}
		for _, k := range g {
			if err := del(ctx, k); err != nil {
				return fmt.Errorf("objstore: delete many: %d of %d keys left: %w", len(keys)-done, len(keys), err)
			}
			done++
		}
	}
	return nil
}
