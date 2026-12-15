package metricsx

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestSnapshotDropsSeriesAbsentFromNextSet(t *testing.T) {
	desc := prometheus.NewDesc("test_gauge", "help", []string{"name"}, nil)
	snap := NewSnapshot(desc)
	reg := prometheus.NewRegistry()
	reg.MustRegister(snap)
	sample := func(name string) prometheus.Metric {
		return prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, 1, name)
	}

	if got := testutil.CollectAndCount(snap); got != 0 {
		t.Fatalf("series before the first Set = %d, want 0", got)
	}
	snap.Set([]prometheus.Metric{sample("a"), sample("b")})
	if got := testutil.CollectAndCount(snap); got != 2 {
		t.Fatalf("series after Set(a, b) = %d, want 2", got)
	}
	snap.Set([]prometheus.Metric{sample("b")})
	if got := testutil.CollectAndCount(snap); got != 1 {
		t.Fatalf("series after Set(b) = %d, want 1", got)
	}
}

func TestRefresherFailureKeepsLastSuccess(t *testing.T) {
	reg := prometheus.NewRegistry()
	cm := NewCollectorMetrics(reg)
	now := time.Unix(1_800_000_000, 0)
	var fail bool
	r := NewRefresher(cm, "runs", time.Hour, func() time.Time { return now }, slog.New(slog.DiscardHandler), func(context.Context) error {
		if fail {
			return errors.New("db down")
		}
		return nil
	})

	r.Refresh(t.Context())
	if got := testutil.ToFloat64(cm.lastSuccess.WithLabelValues("runs")); got != 1_800_000_000 {
		t.Fatalf("last success = %v, want 1800000000", got)
	}

	fail, now = true, now.Add(time.Minute)
	r.Refresh(t.Context())
	if got := testutil.ToFloat64(cm.lastSuccess.WithLabelValues("runs")); got != 1_800_000_000 {
		t.Errorf("last success after a failure = %v, want it unchanged", got)
	}
	if got := testutil.ToFloat64(cm.failures.WithLabelValues("runs")); got != 1 {
		t.Errorf("failures = %v, want 1", got)
	}
}

func TestDescribePinsTheDescStringFormat(t *testing.T) {
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_requests_total", Help: "Requests, with \"quotes\"."}, []string{"route", "code"})
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "test_duration_seconds", Help: "Duration.", Buckets: []float64{1}}, []string{"state"})
	info := prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_build_info", Help: "Build.", ConstLabels: prometheus.Labels{"version": "v1,2", "commit": "abc"}})
	plain := prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_up", Help: "Up."})

	tests := []struct {
		name string
		c    prometheus.Collector
		want []Descriptor
	}{
		{"counter vector", counter, []Descriptor{{Name: "test_requests_total", Labels: []string{"code", "route"}}}},
		{"histogram", histogram, []Descriptor{{Name: "test_duration_seconds", Labels: []string{"state"}}}},
		{"constant labels", info, []Descriptor{{Name: "test_build_info", Labels: []string{"commit", "version"}}}},
		{"no labels", plain, []Descriptor{{Name: "test_up"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Describe(tt.c)
			if len(got) != len(tt.want) || got[0].Name != tt.want[0].Name || !slices.Equal(got[0].Labels, tt.want[0].Labels) {
				t.Errorf("Describe = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestRecordingKeepsRegisteredCollectors(t *testing.T) {
	rec := &Recording{Registerer: prometheus.NewRegistry()}
	a := prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_a", Help: "a"})
	b := prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_b", Help: "b"})
	c := prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_c", Help: "c"})
	rec.MustRegister(a, b)
	if err := rec.Register(c); err != nil {
		t.Fatal(err)
	}
	if len(rec.Collectors) != 3 {
		t.Errorf("recorded %d collectors, want 3", len(rec.Collectors))
	}
	if err := rec.Register(c); err == nil {
		t.Error("registering a collector twice succeeded: the Recording does not delegate")
	}
}
