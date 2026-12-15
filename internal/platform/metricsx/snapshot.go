// Package metricsx holds the building blocks for metrics that are read from a database on a schedule
// instead of counted in process.
package metricsx

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

// Snapshot is a prometheus.Collector that serves the samples stored by the latest Set. A series that
// is absent from the latest Set disappears, and a scrape never sees a half-updated set.
type Snapshot struct {
	descs   []*prometheus.Desc
	samples atomic.Pointer[[]prometheus.Metric]
}

// NewSnapshot returns a Snapshot that describes descs. It serves no samples before the first Set.
func NewSnapshot(descs ...*prometheus.Desc) *Snapshot {
	return &Snapshot{descs: descs}
}

// Set replaces the served samples. The caller must not modify samples afterwards.
func (s *Snapshot) Set(samples []prometheus.Metric) {
	s.samples.Store(&samples)
}

// Describe implements prometheus.Collector.
func (s *Snapshot) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range s.descs {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (s *Snapshot) Collect(ch chan<- prometheus.Metric) {
	samples := s.samples.Load()
	if samples == nil {
		return
	}
	for _, m := range *samples {
		ch <- m
	}
}
