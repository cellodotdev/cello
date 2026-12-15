// Package backoff spaces retries after consecutive failures.
package backoff

import "time"

// Policy spaces retries after consecutive failures: Base doubled per failure up to Max, spread by ±Jitter.
type Policy struct {
	Base, Max time.Duration
	Jitter    float64
}

// Delay returns the wait after the n-th consecutive failure (n ≥ 1); random returns values in [0,1).
func (p Policy) Delay(n int, random func() float64) time.Duration {
	d := p.Base
	for i := 1; i < n && d < p.Max; i++ {
		d *= 2
	}
	d = min(d, p.Max)
	return time.Duration(float64(d) * (1 + p.Jitter*(2*random()-1)))
}
