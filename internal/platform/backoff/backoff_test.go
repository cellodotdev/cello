package backoff

import (
	"testing"
	"time"
)

func fixed(v float64) func() float64 { return func() float64 { return v } }

func TestDelay(t *testing.T) {
	p := Policy{Base: time.Second, Max: 30 * time.Second, Jitter: 0.2}
	tests := []struct {
		name   string
		n      int
		random float64
		want   time.Duration
	}{
		{"first failure without jitter", 1, 0.5, time.Second},
		{"doubles", 2, 0.5, 2 * time.Second},
		{"doubles again", 4, 0.5, 8 * time.Second},
		{"capped", 6, 0.5, 30 * time.Second},
		{"stays capped", 1000, 0.5, 30 * time.Second},
		{"lowest jitter", 3, 0, 3200 * time.Millisecond},
		{"highest jitter", 3, 0.999, time.Duration(float64(4*time.Second) * (1 + 0.2*(2*0.999-1)))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := p.Delay(tt.n, fixed(tt.random)); got != tt.want {
				t.Errorf("Delay(%d) = %v, want %v", tt.n, got, tt.want)
			}
		})
	}
}

func TestDelayJitterStaysWithinBounds(t *testing.T) {
	p := Policy{Base: 500 * time.Millisecond, Max: 8 * time.Second, Jitter: 0.2}
	for n := 1; n <= 8; n++ {
		base := p.Delay(n, fixed(0.5))
		for _, r := range []float64{0, 0.25, 0.999999} {
			got := p.Delay(n, fixed(r))
			if got < time.Duration(float64(base)*0.8) || got > time.Duration(float64(base)*1.2) {
				t.Errorf("Delay(%d) with random %v = %v, outside ±20%% of %v", n, r, got, base)
			}
		}
	}
}
