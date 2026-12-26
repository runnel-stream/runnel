package coordapi

import (
	"context"
	"crypto/sha256"
	"sync"
	"time"
)

// identityTTL is how long an accepted token's user is remembered.
const identityTTL = 30 * time.Second

// identityCacheSize caps the tokens remembered at once.
const identityCacheSize = 64

// identityEntry is one remembered acceptance.
type identityEntry struct {
	user    string
	added   time.Time
	expires time.Time
}

// identityCache remembers, for identityTTL, the user identify gave a token,
// so that a caller polling a route is not reviewed on every request. It is
// keyed by the SHA-256 of the token, never the token itself; an error or an
// empty user is never remembered. When full, expired entries are dropped
// first, then the oldest. It is safe for concurrent use.
type identityCache struct {
	identify Identify
	now      func() time.Time

	mu      sync.Mutex
	entries map[[sha256.Size]byte]identityEntry
}

func newIdentityCache(identify Identify, now func() time.Time) *identityCache {
	return &identityCache{identify: identify, now: now, entries: make(map[[sha256.Size]byte]identityEntry)}
}

// Identify answers like the wrapped Identify, from memory while a token's
// acceptance is younger than identityTTL.
func (c *identityCache) Identify(ctx context.Context, token string) (string, error) {
	key := sha256.Sum256([]byte(token))
	c.mu.Lock()
	e, ok := c.entries[key]
	if ok && c.now().Before(e.expires) {
		c.mu.Unlock()
		return e.user, nil
	}
	if ok {
		delete(c.entries, key)
	}
	c.mu.Unlock()

	user, err := c.identify(ctx, token)
	if err != nil || user == "" {
		return user, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if len(c.entries) >= identityCacheSize {
		c.evict(now)
	}
	c.entries[key] = identityEntry{user: user, added: now, expires: now.Add(identityTTL)}
	return user, nil
}

// evict makes room for one entry: it drops every expired entry, and if
// none was, the oldest. c.mu is held.
func (c *identityCache) evict(now time.Time) {
	for k, e := range c.entries {
		if !now.Before(e.expires) {
			delete(c.entries, k)
		}
	}
	if len(c.entries) < identityCacheSize {
		return
	}
	var oldest [sha256.Size]byte
	var first time.Time
	found := false
	for k, e := range c.entries {
		if !found || e.added.Before(first) {
			oldest, first, found = k, e.added, true
		}
	}
	delete(c.entries, oldest)
}

// size reports how many tokens are remembered, for the tests.
func (c *identityCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
