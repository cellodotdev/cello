package pipelines

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// fakePrunable serves runs from a list, batch at a time, and counts calls.
type fakePrunable struct {
	mu      sync.Mutex
	pending []string
	cutoffs []*time.Time
	limits  []int
	deleted []string
}

func (f *fakePrunable) PrunableRuns(_ context.Context, cutoff *time.Time, limit int) ([]PrunableRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cutoffs = append(f.cutoffs, cutoff)
	f.limits = append(f.limits, limit)
	var runs []PrunableRun
	for _, id := range f.pending[:min(limit, len(f.pending))] {
		runs = append(runs, PrunableRun{ID: id})
	}
	return runs, nil
}

func (f *fakePrunable) DeleteRuns(_ context.Context, ids []string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, ids...)
	f.pending = f.pending[len(ids):]
	return len(ids), nil
}

func (f *fakePrunable) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.cutoffs)
}

func TestPrunerRepeatsUntilABatchComesBackShort(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	runs := &fakePrunable{pending: []string{"a", "b", "c", "d", "e"}}
	p := NewPruner(runs, nil, nil, 7*24*time.Hour, time.Hour, 2, func() time.Time { return now }, slog.New(slog.DiscardHandler))
	p.prune(t.Context())

	if len(runs.deleted) != 5 {
		t.Fatalf("deleted %v, want all 5", runs.deleted)
	}
	if len(runs.cutoffs) != 3 || runs.limits[0] != 2 {
		t.Fatalf("PrunableRuns calls = %d with limits %v, want 3 batches of 2 (2, 2, 1)", len(runs.cutoffs), runs.limits)
	}
	if want := now.Add(-7 * 24 * time.Hour); runs.cutoffs[0] == nil || !runs.cutoffs[0].Equal(want) {
		t.Fatalf("cutoff = %v, want %v", runs.cutoffs[0], want)
	}
}

func TestPrunerWithoutRetentionHasNoCutoff(t *testing.T) {
	runs := &fakePrunable{}
	p := NewPruner(runs, nil, nil, 0, time.Hour, 10, time.Now, slog.New(slog.DiscardHandler))
	p.prune(t.Context())
	if len(runs.cutoffs) != 1 || runs.cutoffs[0] != nil {
		t.Fatalf("cutoffs = %v, want one nil (age pruning disabled, historyLimit still applies)", runs.cutoffs)
	}
}

// TestOnlyTheLeaderPrunes runs two managers with leader election on the same lease, each with a Pruner
// over its own counting fake: only the leader's fake is ever called.
func TestOnlyTheLeaderPrunes(t *testing.T) {
	fakes := []*fakePrunable{{}, {}}
	for i, fake := range fakes {
		mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
			Scheme:                  k8sClient.Scheme(),
			Metrics:                 metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:  "0",
			LeaderElection:          true,
			LeaderElectionID:        "cello-pruner-test",
			LeaderElectionNamespace: "default",
			LeaseDuration:           ptr(2 * time.Second),
			RenewDeadline:           ptr(time.Second),
			RetryPeriod:             ptr(200 * time.Millisecond),
		})
		if err != nil {
			t.Fatalf("manager %d: %v", i, err)
		}
		if err := mgr.Add(NewPruner(fake, nil, nil, time.Hour, 50*time.Millisecond, 10, time.Now, slog.New(slog.DiscardHandler))); err != nil {
			t.Fatal(err)
		}
		go func() { _ = mgr.Start(t.Context()) }()
	}

	time.Sleep(3 * time.Second)
	active := 0
	for _, fake := range fakes {
		if fake.calls() > 0 {
			active++
		}
	}
	if active != 1 {
		t.Fatalf("pruners that ran: %d (calls %d and %d), want exactly the leader's", active, fakes[0].calls(), fakes[1].calls())
	}
}
