package authn

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func jwtExpiring(exp time.Time) string {
	payload := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"exp":%d}`, exp.Unix())))
	return "eyJhbGciOiJSUzI1NiJ9." + payload + ".sig"
}

func countingVerifier(calls *int, err error) Verifier {
	return VerifierFunc(func(context.Context, string) (Principal, error) {
		*calls++
		return serviceAccount, err
	})
}

func TestCache(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)

	tests := []struct {
		name      string
		token     string
		advance   time.Duration
		wantCalls int
	}{
		{name: "within the TTL", token: "opaque", advance: 59 * time.Second, wantCalls: 1},
		{name: "after the TTL", token: "opaque", advance: time.Minute, wantCalls: 2},
		{name: "token expires after the TTL", token: jwtExpiring(start.Add(time.Hour)), advance: 59 * time.Second, wantCalls: 1},
		{name: "token expires before the TTL", token: jwtExpiring(start.Add(10 * time.Second)), advance: 11 * time.Second, wantCalls: 2},
		{name: "token expires before the TTL, still valid", token: jwtExpiring(start.Add(10 * time.Second)), advance: 9 * time.Second, wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			clk := &clock{t: start}
			c := NewCache(countingVerifier(&calls, nil), time.Minute, clk.now)
			if _, err := c.Verify(t.Context(), tt.token); err != nil {
				t.Fatal(err)
			}
			clk.t = start.Add(tt.advance)
			p, err := c.Verify(t.Context(), tt.token)
			if err != nil || p != serviceAccount {
				t.Fatalf("Verify() = %+v, %v", p, err)
			}
			if calls != tt.wantCalls {
				t.Errorf("inner calls = %d, want %d", calls, tt.wantCalls)
			}
		})
	}
}

func TestCacheDoesNotCacheErrors(t *testing.T) {
	calls := 0
	c := NewCache(countingVerifier(&calls, ErrUnauthenticated), time.Minute, time.Now)
	for range 3 {
		if _, err := c.Verify(t.Context(), "bad"); !errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("Verify() error = %v, want ErrUnauthenticated", err)
		}
	}
	if calls != 3 {
		t.Errorf("inner calls = %d, want 3", calls)
	}
}

func TestCacheIsBounded(t *testing.T) {
	const limit = 5
	calls := 0
	clk := &clock{t: time.Unix(1_800_000_000, 0)}
	c := newCache(countingVerifier(&calls, nil), time.Minute, clk.now, limit)

	for i := range 3 * limit {
		if _, err := c.Verify(t.Context(), fmt.Sprintf("token-%d", i)); err != nil {
			t.Fatal(err)
		}
		if n := len(c.entries); n > limit {
			t.Fatalf("after %d tokens the cache holds %d entries, want at most %d", i+1, n, limit)
		}
	}

	clk.t = clk.t.Add(2 * time.Minute)
	if _, err := c.Verify(t.Context(), "fresh"); err != nil {
		t.Fatal(err)
	}
	if n := len(c.entries); n != 1 {
		t.Errorf("expired entries were not dropped on insert into a full cache: %d entries", n)
	}
}
