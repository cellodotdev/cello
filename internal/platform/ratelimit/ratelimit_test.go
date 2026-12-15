package ratelimit

import (
	"strconv"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func TestAllow(t *testing.T) {
	type step struct {
		advance   time.Duration
		key       string
		wantOK    bool
		wantRetry time.Duration
	}
	tests := []struct {
		name       string
		rate, size int
		steps      []step
	}{
		{
			name: "burst, then refusal", rate: 1, size: 2,
			steps: []step{
				{key: "a", wantOK: true}, {key: "a", wantOK: true},
				{key: "a", wantOK: false, wantRetry: time.Second},
			},
		},
		{
			name: "refill by rate", rate: 2, size: 1,
			steps: []step{
				{key: "a", wantOK: true},
				{key: "a", wantOK: false, wantRetry: 500 * time.Millisecond},
				{advance: 250 * time.Millisecond, key: "a", wantOK: false, wantRetry: 250 * time.Millisecond},
				{advance: 250 * time.Millisecond, key: "a", wantOK: true},
				{key: "a", wantOK: false, wantRetry: 500 * time.Millisecond},
			},
		},
		{
			name: "refill stops at the burst", rate: 10, size: 2,
			steps: []step{
				{key: "a", wantOK: true},
				{advance: time.Hour, key: "a", wantOK: true},
				{key: "a", wantOK: true},
				{key: "a", wantOK: false, wantRetry: 100 * time.Millisecond},
			},
		},
		{
			name: "keys are independent", rate: 1, size: 1,
			steps: []step{
				{key: "a", wantOK: true},
				{key: "a", wantOK: false, wantRetry: time.Second},
				{key: "b", wantOK: true},
				{key: "b", wantOK: false, wantRetry: time.Second},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &clock{t: time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)}
			l := New(tt.rate, tt.size, c.now)
			for i, s := range tt.steps {
				c.advance(s.advance)
				ok, retry := l.Allow(s.key)
				if ok != s.wantOK || retry != s.wantRetry {
					t.Fatalf("step %d: Allow(%q) = %v, %v; want %v, %v", i, s.key, ok, retry, s.wantOK, s.wantRetry)
				}
			}
		})
	}
}

func TestIdleBucketsAreForgottenAtTheCap(t *testing.T) {
	c := &clock{t: time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)}
	l := New(1, 1, c.now)
	for i := range maxBuckets {
		l.Allow("key-" + strconv.Itoa(i))
	}
	c.advance(time.Minute) // every bucket is full again
	l.Allow("one more")
	if len(l.buckets) != 1 {
		t.Fatalf("%d buckets after the cap, want only the new key's", len(l.buckets))
	}

	// Buckets that are not full are kept: forgetting them would hand their keys a fresh burst.
	l = New(1, 2, c.now)
	for i := range maxBuckets {
		l.Allow("key-" + strconv.Itoa(i))
	}
	l.Allow("one more")
	if len(l.buckets) != maxBuckets+1 {
		t.Fatalf("%d buckets, want %d: none was full", len(l.buckets), maxBuckets+1)
	}
	if ok, _ := l.Allow("key-0"); !ok {
		t.Fatal("key-0 refused: its second token was never taken")
	}
	if ok, _ := l.Allow("key-0"); ok {
		t.Fatal("key-0 allowed a third call within a burst of 2")
	}
}
