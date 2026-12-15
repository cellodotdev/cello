//go:build integration

package database

import (
	"context"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestListenerReconnectsAndCountsIt(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := t.Context()
	db, err := Open(ctx, url, Pool{MaxOpen: 5, MaxIdle: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	const channel = "itest_listen"
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg, db)
	var notified atomic.Int32
	l := NewListener(url, channel, slog.New(slog.DiscardHandler), func() { notified.Add(1) }, m)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- l.Run(runCtx) }()
	t.Cleanup(func() {
		stop()
		<-done
	})

	waitFor(t, "the first notification after connecting", func() bool { return notified.Load() >= 1 })
	if !l.Connected() {
		t.Error("Connected() is false after the first notification")
	}

	if _, err := db.ExecContext(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = 'LISTEN "itest_listen"'`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the connection to be reported lost", func() bool { return !l.Connected() })
	waitFor(t, "a reconnect to be counted", func() bool {
		return testutil.ToFloat64(m.reconnects.WithLabelValues(channel)) >= 1
	})
	waitFor(t, "a notification after the reconnect", func() bool { return notified.Load() >= 2 })
	waitFor(t, "the connection to be reported up again", l.Connected)
}

func TestPoolMetricsMatchDBStats(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := t.Context()
	db, err := Open(ctx, url, Pool{MaxOpen: 7, MaxIdle: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	reg := prometheus.NewRegistry()
	NewMetrics(reg, db)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, f := range families {
		for _, metric := range f.GetMetric() {
			switch {
			case metric.GetGauge() != nil:
				got[f.GetName()] = metric.GetGauge().GetValue()
			case metric.GetCounter() != nil:
				got[f.GetName()] = metric.GetCounter().GetValue()
			}
		}
	}
	st := db.Stats() // no query runs between the scrape and this read
	want := map[string]float64{
		"cello_db_connections_open":                        float64(st.OpenConnections),
		"cello_db_connections_in_use":                      float64(st.InUse),
		"cello_db_connections_idle":                        float64(st.Idle),
		"cello_db_connections_max_open":                    float64(st.MaxOpenConnections),
		"cello_db_connections_wait_count_total":            float64(st.WaitCount),
		"cello_db_connections_wait_duration_seconds_total": st.WaitDuration.Seconds(),
	}
	for name, w := range want {
		if g, ok := got[name]; !ok || g != w {
			t.Errorf("%s = %v (present: %v), want %v", name, g, ok, w)
		}
	}
	if want["cello_db_connections_max_open"] != 7 {
		t.Errorf("max open = %v, want 7", want["cello_db_connections_max_open"])
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
