package objstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

// DefaultTimeout is the time bound of one attempt of a store call when none
// is given; a whole call is bounded by twice it.
const DefaultTimeout = 30 * time.Second

// errPageTaken stops an inner listing after its first page (bounded).
var errPageTaken = errors.New("objstore: page taken")

var _ singleDeleter = (*bounded)(nil)

type bounded struct {
	s     Store
	bound time.Duration
}

// Bounded returns s with every call given a deadline of 2*perAttempt
// (ListPages and ListDirs: per page; DeleteMany: per request of at most
// 1000 keys). A call that runs out returns an error wrapping
// context.DeadlineExceeded and ErrTimeout. perAttempt must be positive.
func Bounded(s Store, perAttempt time.Duration) Store {
	if perAttempt <= 0 {
		panic(fmt.Sprintf("objstore: bound %s is not positive", perAttempt))
	}
	return &bounded{s: s, bound: 2 * perAttempt}
}

func (b *bounded) PutIfAbsent(ctx context.Context, key string, data []byte, crc32c uint32) error {
	cctx, cancel := context.WithTimeout(ctx, b.bound)
	defer cancel()
	return timedOut(ctx, cctx, b.bound, b.s.PutIfAbsent(cctx, key, data, crc32c))
}

func (b *bounded) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	cctx, cancel := context.WithTimeout(ctx, b.bound)
	defer cancel()
	data, crc, err := b.s.Get(cctx, key)
	return data, crc, timedOut(ctx, cctx, b.bound, err)
}

func (b *bounded) Head(ctx context.Context, key string) (int64, uint32, error) {
	cctx, cancel := context.WithTimeout(ctx, b.bound)
	defer cancel()
	size, crc, err := b.s.Head(cctx, key)
	return size, crc, timedOut(ctx, cctx, b.bound, err)
}

func (b *bounded) Delete(ctx context.Context, key string) error {
	cctx, cancel := context.WithTimeout(ctx, b.bound)
	defer cancel()
	return timedOut(ctx, cctx, b.bound, b.s.Delete(cctx, key))
}

// DeleteMany deletes keys in requests of at most 1000, each an inner
// request under a deadline of its own; when the store deletes one key per
// request, each key by Delete under a deadline of its own.
func (b *bounded) DeleteMany(ctx context.Context, keys []string) error {
	return deleteGroups(ctx, b.s, keys, b.deleteGroup, b.Delete)
}

func (b *bounded) singly() bool {
	d, ok := b.s.(singleDeleter)
	return ok && d.singly()
}

func (b *bounded) deleteGroup(ctx context.Context, keys []string) error {
	cctx, cancel := context.WithTimeout(ctx, b.bound)
	defer cancel()
	return timedOut(ctx, cctx, b.bound, deleteGroupOf(cctx, b.s, keys))
}

// ListDirs fetches each page by an inner call of its own, from where the
// page before ended, under a deadline of its own.
func (b *bounded) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	return listDirs(ctx, prefix, b.ListDirsPage)
}

func (b *bounded) ListDirsPage(ctx context.Context, prefix, startAfter string) ([]string, string, error) {
	cctx, cancel := context.WithTimeout(ctx, b.bound)
	defer cancel()
	dirs, next, err := dirsPage(cctx, b.s, prefix, startAfter)
	return dirs, next, timedOut(ctx, cctx, b.bound, err)
}

// List is ListPages collected, so that a long listing is bounded page by
// page and not as a whole.
func (b *bounded) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return listAll(ctx, b, prefix)
}

// ListPages fetches each page by an inner listing of its own, from the last
// key of the page before, under a deadline of its own; fn runs outside it.
func (b *bounded) ListPages(ctx context.Context, prefix, after string, fn func(page []ObjectInfo) error) error {
	for {
		page, err := b.nextPage(ctx, prefix, after)
		if err != nil || page == nil {
			return err
		}
		if err := fn(page); err != nil {
			return err
		}
		after = page[len(page)-1].Key
	}
}

// nextPage returns the first page after after, or nil at the end.
func (b *bounded) nextPage(ctx context.Context, prefix, after string) ([]ObjectInfo, error) {
	cctx, cancel := context.WithTimeout(ctx, b.bound)
	defer cancel()
	var page []ObjectInfo
	err := b.s.ListPages(cctx, prefix, after, func(p []ObjectInfo) error {
		page = p
		return errPageTaken
	})
	if errors.Is(err, errPageTaken) {
		return page, nil
	}
	return nil, timedOut(ctx, cctx, b.bound, err)
}

// timedOut returns err, wrapping ErrTimeout and context.DeadlineExceeded
// when the call ran out of bound: when the bounded context cctx expired
// before the caller's ctx ended, or when err is a network timeout (one
// attempt that ran out). An error the caller's own context caused is
// returned as it is.
func timedOut(ctx, cctx context.Context, bound time.Duration, err error) error {
	if err == nil || errors.Is(err, ErrTimeout) || ctx.Err() != nil {
		return err
	}
	var ne net.Error
	if !errors.Is(cctx.Err(), context.DeadlineExceeded) && !(errors.As(err, &ne) && ne.Timeout()) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w (%s): %w", ErrTimeout, bound, err)
	}
	return fmt.Errorf("%w (%s): %w: %w", ErrTimeout, bound, context.DeadlineExceeded, err)
}
