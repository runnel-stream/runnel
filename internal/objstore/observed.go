package objstore

import (
	"context"
	"errors"
	"time"
)

var _ singleDeleter = (*observed)(nil)

// Observer is told of every call: op is one of "put", "get", "head",
// "list", "delete", "delete_many" (OpPut ... OpDeleteMany).
type Observer interface {
	ObserveStore(op string, d time.Duration, err error)
}

type observed struct {
	s Store
	o Observer
}

// Observed returns s with every call reported to o when it returns.
func Observed(s Store, o Observer) Store {
	return &observed{s: s, o: o}
}

func (w *observed) done(op string, began time.Time, err error) {
	w.o.ObserveStore(op, time.Since(began), err)
}

func (w *observed) PutIfAbsent(ctx context.Context, key string, data []byte, crc32c uint32) error {
	began := time.Now()
	err := w.s.PutIfAbsent(ctx, key, data, crc32c)
	w.done(OpPut, began, err)
	return err
}

func (w *observed) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	began := time.Now()
	data, crc, err := w.s.Get(ctx, key)
	w.done(OpGet, began, err)
	return data, crc, err
}

func (w *observed) Head(ctx context.Context, key string) (int64, uint32, error) {
	began := time.Now()
	size, crc, err := w.s.Head(ctx, key)
	w.done(OpHead, began, err)
	return size, crc, err
}

func (w *observed) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	began := time.Now()
	objs, err := w.s.List(ctx, prefix)
	w.done(OpList, began, err)
	return objs, err
}

// ListPages is reported once, when the listing ends; the time includes
// fn's. A listing that fn stopped is reported as a success: the error is
// not the store's.
func (w *observed) ListPages(ctx context.Context, prefix, after string, fn func(page []ObjectInfo) error) error {
	began := time.Now()
	var fnErr error
	err := w.s.ListPages(ctx, prefix, after, func(page []ObjectInfo) error {
		fnErr = fn(page)
		return fnErr
	})
	if fnErr != nil && err == fnErr {
		w.done(OpList, began, nil)
	} else {
		w.done(OpList, began, err)
	}
	return err
}

func (w *observed) Delete(ctx context.Context, key string) error {
	began := time.Now()
	err := w.s.Delete(ctx, key)
	w.done(OpDelete, began, err)
	return err
}

// ListDirs is reported once per page ("list").
func (w *observed) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	return listDirs(ctx, prefix, w.ListDirsPage)
}

func (w *observed) ListDirsPage(ctx context.Context, prefix, startAfter string) ([]string, string, error) {
	began := time.Now()
	dirs, next, err := dirsPage(ctx, w.s, prefix, startAfter)
	w.done(OpList, began, err)
	return dirs, next, err
}

// DeleteMany is reported once per request of at most 1000 keys
// ("delete_many"); an empty list makes no request. When the store deletes
// one key per request, each key is reported as a "delete". The request
// that taught the store it has no batch deletion is not reported: it is
// no failure of the store.
func (w *observed) DeleteMany(ctx context.Context, keys []string) error {
	return deleteGroups(ctx, w.s, keys, w.deleteGroup, w.Delete)
}

func (w *observed) singly() bool {
	d, ok := w.s.(singleDeleter)
	return ok && d.singly()
}

func (w *observed) deleteGroup(ctx context.Context, keys []string) error {
	began := time.Now()
	err := deleteGroupOf(ctx, w.s, keys)
	if !errors.Is(err, errNoBatchDelete) {
		w.done(OpDeleteMany, began, err)
	}
	return err
}
