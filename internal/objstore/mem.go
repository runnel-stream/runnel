package objstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// errPutReported is what PutIfAbsent returns after a write that landed when
// PutSucceedsButReportsError is armed.
var errPutReported = errors.New("objstore: mem: injected error after successful put")

type memObject struct {
	data   []byte
	crc32c uint32
}

type failure struct {
	n   int
	err error
}

// stall holds back the calls of its ops (all when ops is nil) until done is
// closed.
type stall struct {
	ops  map[string]bool
	done chan struct{}
}

// defaultMemPageSize is the page size of Mem.ListPages unless SetPageSize
// changes it.
const defaultMemPageSize = 1000

// Mem is an in-memory Store with fault injection, for tests. It is safe for
// concurrent use.
type Mem struct {
	mu             sync.Mutex
	objects        map[string]memObject
	fail           map[string]failure // keyed by op
	putLandsButErr int
	deleteAfter    *failure // FailDeleteManyAfter: n keys, then err
	stalls         []*stall
	calls          map[string]int
	pageSize       int
}

var _ Store = (*Mem)(nil)

// NewMem returns an empty Mem.
func NewMem() *Mem {
	return &Mem{
		objects:  map[string]memObject{},
		fail:     map[string]failure{},
		calls:    map[string]int{},
		pageSize: defaultMemPageSize,
	}
}

// FailNext makes the next n calls of op ("put", "get", "list", "head",
// "delete" or "delete_many") return err without effect. A listing
// (ListPages, ListDirs) fails before its first page.
func (m *Mem) FailNext(op string, n int, err error) {
	switch op {
	case OpPut, OpGet, OpList, OpHead, OpDelete, OpDeleteMany:
	default:
		panic(fmt.Sprintf("objstore: mem: unknown op %q", op))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fail[op] = failure{n: n, err: err}
}

// Stall makes the calls of ops ("put", "get", "head", "list", "delete",
// "delete_many"; all when none is named) block until release is called or the call's context
// ends (the call then returns the context's error without effect). A
// listing blocks before each page. A stalled call that is let go goes on
// as it would have, armed failures included. release may be called more
// than once.
func (m *Mem) Stall(ops ...string) (release func()) {
	st := &stall{done: make(chan struct{})}
	if len(ops) > 0 {
		st.ops = map[string]bool{}
		for _, op := range ops {
			switch op {
			case OpPut, OpGet, OpHead, OpList, OpDelete, OpDeleteMany:
			default:
				panic(fmt.Sprintf("objstore: mem: unknown op %q", op))
			}
			st.ops[op] = true
		}
	}
	m.mu.Lock()
	m.stalls = append(m.stalls, st)
	m.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			for i, s := range m.stalls {
				if s == st {
					m.stalls = append(m.stalls[:i], m.stalls[i+1:]...)
					break
				}
			}
			m.mu.Unlock()
			close(st.done)
		})
	}
}

// SetPageSize sets the largest page ListPages hands on, and the most
// entries (directories and objects directly under the prefix) of a page of
// ListDirs; the default is 1000.
func (m *Mem) SetPageSize(n int) {
	if n <= 0 {
		panic(fmt.Sprintf("objstore: mem: page size %d is not positive", n))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pageSize = n
}

// Calls returns how many calls of op have started (a listing counts once,
// whatever its pages; a DeleteMany once, whatever its keys).
func (m *Mem) Calls(op string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[op]
}

// begin counts a call of op and waits out the stalls on it.
func (m *Mem) begin(ctx context.Context, op string) error {
	m.mu.Lock()
	m.calls[op]++
	m.mu.Unlock()
	return m.wait(ctx, op)
}

// wait blocks until every stall on op present now is released, or ctx
// ends.
func (m *Mem) wait(ctx context.Context, op string) error {
	m.mu.Lock()
	var held []chan struct{}
	for _, st := range m.stalls {
		if st.ops == nil || st.ops[op] {
			held = append(held, st.done)
		}
	}
	m.mu.Unlock()
	for _, done := range held {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// FailDeleteManyAfter makes the next DeleteMany delete its first keys
// keys (in the order given) and then return err, as a batch deletion cut
// short does. It is used up by that call. A failure armed by
// FailNext("delete_many") comes first and deletes nothing.
func (m *Mem) FailDeleteManyAfter(keys int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deleteAfter = &failure{n: keys, err: err}
}

// PutSucceedsButReportsError makes the next n PutIfAbsent calls store the
// object and still return a non-nil error, as when a timeout follows a
// successful write.
func (m *Mem) PutSucceedsButReportsError(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putLandsButErr = n
}

// injected consumes one armed failure for op. The caller holds m.mu.
func (m *Mem) injected(op string) error {
	f := m.fail[op]
	if f.n <= 0 {
		return nil
	}
	f.n--
	m.fail[op] = f
	return f.err
}

func (m *Mem) PutIfAbsent(ctx context.Context, key string, data []byte, crc32c uint32) error {
	if err := m.begin(ctx, OpPut); err != nil {
		return err
	}
	if err := checkCRC(key, data, crc32c); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.injected(OpPut); err != nil {
		return err
	}
	if _, ok := m.objects[key]; ok {
		return fmt.Errorf("%w: %s", ErrExists, key)
	}
	m.objects[key] = memObject{data: bytes.Clone(data), crc32c: crc32c}
	if m.putLandsButErr > 0 {
		m.putLandsButErr--
		return errPutReported
	}
	return nil
}

func (m *Mem) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if err := m.begin(ctx, OpGet); err != nil {
		return nil, 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.injected(OpGet); err != nil {
		return nil, 0, err
	}
	o, ok := m.objects[key]
	if !ok {
		return nil, 0, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if err := checkCRC(key, o.data, o.crc32c); err != nil {
		return nil, 0, err
	}
	return bytes.Clone(o.data), o.crc32c, nil
}

func (m *Mem) Head(ctx context.Context, key string) (int64, uint32, error) {
	if err := m.begin(ctx, OpHead); err != nil {
		return 0, 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.injected(OpHead); err != nil {
		return 0, 0, err
	}
	o, ok := m.objects[key]
	if !ok {
		return 0, 0, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	return int64(len(o.data)), o.crc32c, nil
}

func (m *Mem) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return listAll(ctx, m, prefix)
}

// ListPages reads each page when it is due, so that it sees writes made
// while fn ran on the page before.
func (m *Mem) ListPages(ctx context.Context, prefix, after string, fn func(page []ObjectInfo) error) error {
	m.mu.Lock()
	m.calls[OpList]++
	m.mu.Unlock()
	for first := true; ; first = false {
		if err := m.wait(ctx, OpList); err != nil {
			return err
		}
		m.mu.Lock()
		if first {
			if err := m.injected(OpList); err != nil {
				m.mu.Unlock()
				return err
			}
		}
		page, size := m.page(prefix, after), m.pageSize
		m.mu.Unlock()
		if len(page) == 0 {
			return nil
		}
		if err := fn(page); err != nil {
			return err
		}
		if len(page) < size {
			return nil
		}
		after = page[len(page)-1].Key
	}
}

// page returns the first m.pageSize objects whose key starts with prefix
// and is greater than after, in key order. The caller holds m.mu.
func (m *Mem) page(prefix, after string) []ObjectInfo {
	var out []ObjectInfo
	for k, o := range m.objects {
		if strings.HasPrefix(k, prefix) && k > after {
			out = append(out, ObjectInfo{Key: k, Size: int64(len(o.data))})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	if len(out) > m.pageSize {
		out = out[:m.pageSize:m.pageSize]
	}
	return out
}

// Delete removes key; a missing key is not an error.
func (m *Mem) Delete(ctx context.Context, key string) error {
	if err := m.begin(ctx, OpDelete); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.injected(OpDelete); err != nil {
		return err
	}
	delete(m.objects, key)
	return nil
}

// DeleteMany removes keys in one call; a missing key is not an error. An
// empty list makes no call.
func (m *Mem) DeleteMany(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	if err := m.begin(ctx, OpDeleteMany); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.injected(OpDeleteMany); err != nil {
		return err
	}
	if f := m.deleteAfter; f != nil {
		m.deleteAfter = nil
		for _, k := range keys[:min(f.n, len(keys))] {
			delete(m.objects, k)
		}
		return f.err
	}
	for _, k := range keys {
		delete(m.objects, k)
	}
	return nil
}

// ListDirs is a listing ("list") that reads each page when it is due, as
// ListPages does.
func (m *Mem) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	m.calls[OpList]++
	m.mu.Unlock()
	first := true
	return listDirs(ctx, prefix, func(ctx context.Context, prefix, startAfter string) ([]string, string, error) {
		f := first
		first = false
		return m.dirsPage(ctx, prefix, startAfter, f)
	})
}

// ListDirsPage is one page of ListDirs, counted as a listing of its own.
func (m *Mem) ListDirsPage(ctx context.Context, prefix, startAfter string) ([]string, string, error) {
	m.mu.Lock()
	m.calls[OpList]++
	m.mu.Unlock()
	return m.dirsPage(ctx, prefix, startAfter, true)
}

// dirsPage returns the page of ListDirs after startAfter, as S3 would with
// a delimiter: the first m.pageSize entries in key order, an entry being
// either a directory (its common prefix) or an object directly under
// prefix. first arms an injected failure.
func (m *Mem) dirsPage(ctx context.Context, prefix, startAfter string, first bool) ([]string, string, error) {
	if err := m.wait(ctx, OpList); err != nil {
		return nil, "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if first {
		if err := m.injected(OpList); err != nil {
			return nil, "", err
		}
	}
	isDir := map[string]bool{} // entry -> whether it is a common prefix
	var entries []string
	for k := range m.objects {
		if !strings.HasPrefix(k, prefix) || k <= startAfter {
			continue
		}
		e, dir := k, false
		if d, ok := splitDir(prefix, k); ok {
			e, dir = d, true
		}
		if _, ok := isDir[e]; !ok {
			isDir[e] = dir
			entries = append(entries, e)
		}
	}
	sort.Strings(entries)
	more := len(entries) > m.pageSize
	if more {
		entries = entries[:m.pageSize]
	}
	var dirs []string
	for _, e := range entries {
		if isDir[e] {
			dirs = append(dirs, dirName(prefix, e))
		}
	}
	if !more {
		return dirs, "", nil
	}
	last := entries[len(entries)-1]
	if isDir[last] {
		last = pastDir(last)
	}
	return dirs, last, nil
}

// Bytes returns the sum of the sizes of the objects under prefix.
func (m *Mem) Bytes(prefix string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for k, o := range m.objects {
		if strings.HasPrefix(k, prefix) {
			n += int64(len(o.data))
		}
	}
	return n
}

// Keys returns the keys under prefix, sorted.
func (m *Mem) Keys(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}
