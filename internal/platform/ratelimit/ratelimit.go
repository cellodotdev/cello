// Package ratelimit limits how often a key may do something, with one token bucket per key.
package ratelimit

import (
	"math"
	"sync"
	"time"
)

// maxBuckets is the number of keys the limiter remembers before it forgets the idle ones.
const maxBuckets = 10000

type bucket struct {
	tokens float64
	at     time.Time // when tokens was last brought up to date
}

// Limiter is a set of token buckets, one per key: each holds up to burst tokens, refilled at rate per second,
// and an allowed call takes one. It is safe for concurrent use.
type Limiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	now     func() time.Time
	buckets map[string]*bucket
}

// New returns a Limiter that allows perSecond calls per second per key, and burst calls at once. now is time.Now
// in production.
func New(perSecond, burst int, now func() time.Time) *Limiter {
	return &Limiter{rate: float64(perSecond), burst: float64(burst), now: now, buckets: make(map[string]*bucket)}
}

// Allow takes a token of key's bucket. When there is none, ok is false and retryAfter is how long until there is
// one. A key seen for the first time starts with a full bucket.
func (l *Limiter) Allow(key string) (ok bool, retryAfter time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b, found := l.buckets[key]
	if !found {
		if len(l.buckets) >= maxBuckets {
			l.forgetFull(now)
		}
		b = &bucket{tokens: l.burst, at: now}
		l.buckets[key] = b
	}
	b.tokens = math.Min(l.burst, b.tokens+l.rate*now.Sub(b.at).Seconds())
	b.at = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	return false, time.Duration(math.Ceil((1 - b.tokens) / l.rate * float64(time.Second)))
}

// forgetFull deletes the buckets that are full at now: a key that comes back starts with a full bucket anyway.
// Callers hold l.mu.
func (l *Limiter) forgetFull(now time.Time) {
	for key, b := range l.buckets {
		if b.tokens+l.rate*now.Sub(b.at).Seconds() >= l.burst {
			delete(l.buckets, key)
		}
	}
}
