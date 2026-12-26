// Package segcache is the coordinator's cache of whole immutable objects:
// the segments of streams and the parts and release records of parallel
// nodes. One Cache serves a whole process, bounded in bytes; the least
// recently used entries leave first.
//
// Entries are keyed by object key. The objects cached are never rewritten
// with other bytes (segment keys name the epoch, part keys the execution,
// and every write is a conditional create), so an entry is never stale for
// its key. The cache checks what it can of that cheaply: a key added again
// with another length replaces its entry, and the event is counted
// (Replaced) and logged (SetLogf), since it means the invariant broke. Whether a key is still part of what a reader may read is the
// reader's question, answered before it asks the cache (a stream resolves
// an offset to a key through its current view).
//
// Returned slices: the cache returns the bytes it stores, without copying,
// and the stored bytes are never modified by anyone. The cache never
// writes to them; callers must not either, and a caller that gives bytes
// to Add (or returns them from a fetch) must not modify them afterwards.
// Under that rule any number of goroutines may hold and read slices of one
// object for as long as they like, also after its entry has left the
// cache. A returned slice's capacity ends at its length, so an append
// copies instead of writing into stored bytes.
package segcache

import (
	"container/list"
	"context"
	"sync"
)

// Observer is told of the cache's work; nil is allowed. Its methods are
// called with the cache's lock held and must not block or call the cache.
type Observer interface {
	// CacheHit counts a Get served without a fetch of its own: from an
	// entry, or by waiting for a fetch another Get started.
	CacheHit()
	// CacheMiss counts a Get that started a fetch.
	CacheMiss()
	// CacheBytes reports the bytes now kept, after every change.
	CacheBytes(n int64)
}

// Cache is a byte-bounded cache of whole objects shared by every reader of
// a process. It is safe for concurrent use.
type Cache struct {
	budget int64
	obs    Observer

	mu      sync.Mutex
	entries map[string]*list.Element // of *entry
	lru     *list.List               // most recently used first
	bytes   int64
	flights map[string]*flight
	// replaced counts entries replaced by bytes of another length.
	replaced int64
	logf     func(string, ...any)
}

type entry struct {
	key  string
	data []byte
}

// flight is one fetch of a key and the Gets waiting for it.
type flight struct {
	done    chan struct{} // closed once data and err are set
	data    []byte
	err     error
	waiters int // Gets waiting; guarded by Cache.mu
	// forgotten: Forget was called for the key while the fetch ran, so
	// its result is returned to the waiters and not kept.
	forgotten bool
	cancel    context.CancelFunc // ends the fetch once no Get waits
}

// New returns a cache keeping at most budget bytes of objects. With budget
// 0 nothing is kept, and concurrent Gets of one key still share one fetch.
func New(budget int64, o Observer) *Cache {
	return &Cache{budget: max(budget, 0), obs: o,
		entries: map[string]*list.Element{}, lru: list.New(), flights: map[string]*flight{}}
}

// Get returns the whole object under key. On a miss it calls fetch once
// however many callers wait, and keeps the result within the budget (least
// recently used entries leave first); a fetch error reaches every waiter
// and nothing is kept, so the next Get fetches again. fetch runs in a
// goroutine of its own with a context that ends once no caller waits for
// it any more; a caller whose ctx ends returns ctx.Err() while the others
// still get the result. Peeking does not count as using an entry; a Get
// does.
func (c *Cache) Get(ctx context.Context, key string, fetch func(context.Context) ([]byte, error)) ([]byte, error) {
	c.mu.Lock()
	if e, ok := c.entries[key]; ok {
		c.lru.MoveToFront(e)
		c.observe(Observer.CacheHit)
		c.mu.Unlock()
		return e.Value.(*entry).data, nil
	}
	f, ok := c.flights[key]
	if ok {
		c.observe(Observer.CacheHit)
	} else {
		c.observe(Observer.CacheMiss)
		f = c.start(key, fetch)
	}
	f.waiters++
	c.mu.Unlock()

	select {
	case <-f.done:
		return f.data, f.err
	case <-ctx.Done():
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-f.done: // finished meanwhile: the result is there
		return f.data, f.err
	default:
	}
	f.waiters--
	if f.waiters == 0 {
		// Nobody waits: end the fetch, and let a later Get start its own
		// rather than join a cancelled one.
		f.cancel()
		if c.flights[key] == f {
			delete(c.flights, key)
		}
	}
	return nil, ctx.Err()
}

// start begins the fetch of key; c.mu is held.
func (c *Cache) start(key string, fetch func(context.Context) ([]byte, error)) *flight {
	fctx, cancel := context.WithCancel(context.Background())
	f := &flight{done: make(chan struct{}), cancel: cancel}
	c.flights[key] = f
	go func() {
		defer cancel()
		data, err := fetch(fctx)
		if err == nil {
			data = data[:len(data):len(data)]
		}
		c.mu.Lock()
		f.data, f.err = data, err
		if c.flights[key] == f {
			delete(c.flights, key)
		}
		var had int
		if err == nil && !f.forgotten {
			had = c.keep(key, data)
		}
		close(f.done)
		logf := c.logf
		c.mu.Unlock()
		c.logReplaced(logf, key, had, len(data))
	}()
	return f
}

// Add keeps data under key, as the most recently used entry: a segment or
// part this process has just written. data must never be modified
// afterwards. An object larger than the budget is not kept.
func (c *Cache) Add(key string, data []byte) {
	c.mu.Lock()
	had := c.keep(key, data[:len(data):len(data)])
	logf := c.logf
	c.mu.Unlock()
	c.logReplaced(logf, key, had, len(data))
}

// SetLogf makes the cache log each entry it replaces with bytes of another
// length (nil: no log). Call it before the cache is used.
func (c *Cache) SetLogf(logf func(string, ...any)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.logf = logf
}

// Replaced is the number of entries replaced because their key was added
// again with another length: objects re-created with other bytes, which
// the store's rules say never happens.
func (c *Cache) Replaced() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replaced
}

// logReplaced logs one replacement (had is the old length, -1 when keep
// replaced nothing).
func (c *Cache) logReplaced(logf func(string, ...any), key string, had, got int) {
	if had < 0 || logf == nil {
		return
	}
	logf("segment cache: object %q was added again with %d bytes, it had %d bytes: an object was re-created with other bytes; the new bytes replace the old (a defect: please report it)", key, got, had)
}

// keep adds or refreshes key's entry within the budget; c.mu is held. A
// key kept with another length is replaced by data (counted); keep then
// returns the old length, else -1.
func (c *Cache) keep(key string, data []byte) (had int) {
	had = -1
	if e, ok := c.entries[key]; ok {
		old := e.Value.(*entry).data
		if len(old) == len(data) {
			c.lru.MoveToFront(e) // the same object: its bytes are already kept
			return had
		}
		had = len(old)
		c.replaced++
		c.removeLocked(e)
	}
	n := int64(len(data))
	if n > c.budget {
		c.reportBytes()
		return had
	}
	c.entries[key] = c.lru.PushFront(&entry{key: key, data: data})
	c.bytes += n
	for c.bytes > c.budget {
		c.removeLocked(c.lru.Back())
	}
	c.reportBytes()
	return had
}

// Peek returns key's object when it is kept. It never fetches and never
// changes which entries leave first.
func (c *Cache) Peek(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		return e.Value.(*entry).data, true
	}
	return nil, false
}

// Forget drops key's entry, if any: the object was deleted, or is no longer
// part of what any reader of this process may read. A fetch of key running
// meanwhile still serves its waiters but is not kept.
func (c *Cache) Forget(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f, ok := c.flights[key]; ok {
		f.forgotten = true
	}
	if e, ok := c.entries[key]; ok {
		c.removeLocked(e)
		c.reportBytes()
	}
}

// Budget is the most bytes the cache keeps; an object larger than it is
// served and not kept.
func (c *Cache) Budget() int64 { return c.budget }

// Bytes is the size of the objects kept.
func (c *Cache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

func (c *Cache) removeLocked(e *list.Element) {
	en := c.lru.Remove(e).(*entry)
	delete(c.entries, en.key)
	c.bytes -= int64(len(en.data))
}

func (c *Cache) observe(f func(Observer)) {
	if c.obs != nil {
		f(c.obs)
	}
}

func (c *Cache) reportBytes() {
	if c.obs != nil {
		c.obs.CacheBytes(c.bytes)
	}
}
