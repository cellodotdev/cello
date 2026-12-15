package authn

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"time"
)

// maxCacheEntries bounds the memory a flood of distinct valid tokens can take.
const maxCacheEntries = 10000

// NewCache wraps v so that a successful verification is reused for ttl, and never past the token's own expiry.
// Errors are never cached, so an invalid token costs one review per request.
func NewCache(v Verifier, ttl time.Duration, now func() time.Time) Verifier {
	return newCache(v, ttl, now, maxCacheEntries)
}

func newCache(v Verifier, ttl time.Duration, now func() time.Time, limit int) *cache {
	return &cache{inner: v, ttl: ttl, now: now, limit: limit, entries: make(map[[sha256.Size]byte]entry)}
}

type entry struct {
	principal Principal
	expires   time.Time
}

type cache struct {
	inner Verifier
	ttl   time.Duration
	now   func() time.Time
	limit int

	mu      sync.Mutex
	entries map[[sha256.Size]byte]entry
}

func (c *cache) Verify(ctx context.Context, token string) (Principal, error) {
	key := sha256.Sum256([]byte(token))
	now := c.now()

	c.mu.Lock()
	e, ok := c.entries[key]
	c.mu.Unlock()
	if ok && now.Before(e.expires) {
		return e.principal, nil
	}

	p, err := c.inner.Verify(ctx, token)
	if err != nil {
		return Principal{}, err
	}
	expires := now.Add(c.ttl)
	if exp, ok := tokenExpiry(token); ok && exp.Before(expires) {
		expires = exp
	}
	c.store(key, entry{principal: p, expires: expires}, now)
	return p, nil
}

func (c *cache) store(key [sha256.Size]byte, e entry, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.entries[key]; !exists && len(c.entries) >= c.limit {
		for k, old := range c.entries {
			if !now.Before(old.expires) {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= c.limit {
			c.entries = make(map[[sha256.Size]byte]entry)
		}
	}
	c.entries[key] = e
}

// tokenExpiry reads the exp claim of a JWT without verifying it: the cache only uses it to cache for less time,
// and the token was verified by the inner Verifier.
func tokenExpiry(token string) (time.Time, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp == 0 {
		return time.Time{}, false
	}
	return time.Unix(claims.Exp, 0), true
}
