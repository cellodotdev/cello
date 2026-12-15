package workers

import (
	"encoding/json"
	"testing"
	"time"
)

func TestRetryDelay(t *testing.T) {
	exp := Policy{MaxAttempts: 100, BackoffType: "Exponential", BackoffInitial: 30 * time.Second}
	tests := []struct {
		name    string
		policy  Policy
		attempt int
		want    time.Duration
	}{
		{"no backoff", Policy{MaxAttempts: 3}, 1, 0},
		{"fixed first", Policy{BackoffType: "Fixed", BackoffInitial: 5 * time.Second}, 1, 5 * time.Second},
		{"fixed later", Policy{BackoffType: "Fixed", BackoffInitial: 5 * time.Second}, 7, 5 * time.Second},
		{"exponential first", exp, 1, 30 * time.Second},
		{"exponential second", exp, 2, time.Minute},
		{"exponential third", exp, 3, 2 * time.Minute},
		{"exponential capped", Policy{BackoffType: "Exponential", BackoffInitial: 30 * time.Second, BackoffMax: 100 * time.Second}, 3, 100 * time.Second},
		{"exponential uncapped stops at 30 days", exp, 100, maxBackoff},
		{"exponential max above 30 days", Policy{BackoffType: "Exponential", BackoffInitial: time.Hour, BackoffMax: 90 * 24 * time.Hour}, 100, maxBackoff},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.policy.retryDelay(tt.attempt); got != tt.want {
				t.Fatalf("retryDelay(%d) = %v, want %v", tt.attempt, got, tt.want)
			}
		})
	}
}

func TestPauseLength(t *testing.T) {
	p := Policy{PauseInitial: 30 * time.Second, PauseMax: 5 * time.Minute}
	tests := []struct {
		count int
		want  time.Duration
	}{{0, 30 * time.Second}, {1, time.Minute}, {2, 2 * time.Minute}, {3, 4 * time.Minute}, {4, 5 * time.Minute}, {100, 5 * time.Minute}}
	for _, tt := range tests {
		if got := pauseLength(p, tt.count); got != tt.want {
			t.Errorf("pauseLength(count %d) = %v, want %v", tt.count, got, tt.want)
		}
	}
}

func TestCandidateOrder(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	older := candidate{id: "a", priority: 0, createdAt: now}
	newer := candidate{id: "b", priority: 0, createdAt: now.Add(time.Second)}
	urgent := candidate{id: "c", priority: 10, createdAt: now.Add(time.Minute)}
	lazy := candidate{id: "d", priority: -100, createdAt: now.Add(-time.Hour)}
	sameTime := candidate{id: "e", priority: 0, createdAt: now}
	tests := []struct {
		name        string
		first, next candidate
	}{
		{"equal priority: oldest first", older, newer},
		{"higher priority first although newer", urgent, older},
		{"lower priority last although older", newer, lazy},
		{"same time: lower id first", older, sameTime},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.first.before(tt.next) || tt.next.before(tt.first) {
				t.Fatalf("%s should be claimed before %s", tt.first.id, tt.next.id)
			}
		})
	}
}

func TestPickCandidates(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	mk := func(id, name string, age time.Duration, parallel, rateMax int) candidate {
		return candidate{id: id, queue: queueKey{name: name}, createdAt: now.Add(-age), maxParallel: parallel, rateMax: rateMax, ratePeriod: time.Second}
	}
	t.Run("capacity bounds the picks", func(t *testing.T) {
		u := &usage{now: now, assigned: map[queueKey]int{}, windows: map[windowKey]window{}}
		picked, _ := pickCandidates([]candidate{mk("a", "q", 3, 0, 0), mk("b", "q", 2, 0, 0), mk("c", "q", 1, 0, 0)}, 2, u)
		if len(picked) != 2 || picked[0].id != "a" || picked[1].id != "b" {
			t.Fatalf("picked %+v", picked)
		}
	})
	t.Run("maxParallel counts assigned tasks and picks", func(t *testing.T) {
		u := &usage{now: now, assigned: map[queueKey]int{{name: "q"}: 1}, windows: map[windowKey]window{}}
		picked, _ := pickCandidates([]candidate{mk("a", "q", 3, 2, 0), mk("b", "q", 2, 2, 0), mk("free", "other", 1, 0, 0)}, 5, u)
		if len(picked) != 2 || picked[0].id != "a" || picked[1].id != "free" {
			t.Fatalf("picked %+v, want a (limit 2, 1 assigned) and the unlimited task, not b", picked)
		}
	})
	t.Run("rate limit counts claims in the window and reports when it frees", func(t *testing.T) {
		oldest := now.Add(-600 * time.Millisecond)
		u := &usage{now: now, assigned: map[queueKey]int{}, windows: map[windowKey]window{{queue: queueKey{name: "q"}, period: time.Second}: {count: 3, oldest: oldest}}}
		picked, freeAt := pickCandidates([]candidate{mk("a", "q", 3, 0, 4), mk("b", "q", 2, 0, 4)}, 5, u)
		if len(picked) != 1 || picked[0].id != "a" {
			t.Fatalf("picked %+v, want only a (3 of 4 claims used)", picked)
		}
		if want := oldest.Add(time.Second); !freeAt.Equal(want) {
			t.Fatalf("rateFreeAt = %v, want the oldest claim's window end %v", freeAt, want)
		}
	})
	t.Run("an empty window starts at now", func(t *testing.T) {
		u := &usage{now: now, assigned: map[queueKey]int{}, windows: map[windowKey]window{}}
		picked, freeAt := pickCandidates([]candidate{mk("a", "q", 3, 0, 1), mk("b", "q", 2, 0, 1)}, 5, u)
		if len(picked) != 1 || !freeAt.Equal(now.Add(time.Second)) {
			t.Fatalf("picked %+v, rateFreeAt %v", picked, freeAt)
		}
	})
}

func TestSettle(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	later := func(d time.Duration) *time.Time { v := now.Add(d); return &v }
	retrying := Policy{MaxAttempts: 3, BackoffType: "Exponential", BackoffInitial: 30 * time.Second}
	failed := Result{State: StateFailed, ErrorMessage: "boom"}
	fortyFive := 45 * time.Second
	fiveMinutes := 5 * time.Minute
	pauseEnd := now.Add(30 * time.Second)

	tests := []struct {
		name   string
		task   lockedTask
		result Result
		want   transition
	}{
		{
			name:   "succeeded",
			task:   lockedTask{Attempt: 2, Policy: retrying},
			result: Result{State: StateSucceeded, Output: json.RawMessage(`1`)},
			want:   transition{State: StateSucceeded, Attempt: 2, Output: json.RawMessage(`1`)},
		},
		{
			name:   "failed with attempts left waits for the backoff",
			task:   lockedTask{Attempt: 1, Policy: retrying},
			result: failed,
			want:   transition{State: StateQueued, Attempt: 1, NotBefore: later(30 * time.Second), Message: "boom"},
		},
		{
			name:   "failed second attempt doubles the backoff",
			task:   lockedTask{Attempt: 2, Policy: retrying},
			result: failed,
			want:   transition{State: StateQueued, Attempt: 2, NotBefore: later(time.Minute), Message: "boom"},
		},
		{
			name:   "failed without backoff is claimable at once",
			task:   lockedTask{Attempt: 1, Policy: Policy{MaxAttempts: 2}},
			result: failed,
			want:   transition{State: StateQueued, Attempt: 1, Message: "boom"},
		},
		{
			name:   "failed on the last attempt",
			task:   lockedTask{Attempt: 3, Policy: retrying},
			result: failed,
			want:   transition{State: StateFailed, Attempt: 3, Message: "boom"},
		},
		{
			name:   "failed not retryable",
			task:   lockedTask{Attempt: 1, Policy: retrying},
			result: Result{State: StateFailed, ErrorMessage: "boom", NonRetryable: true},
			want:   transition{State: StateFailed, Attempt: 1, Message: "boom"},
		},
		{
			name:   "retry counted uses the stage backoff",
			task:   lockedTask{Attempt: 1, Policy: retrying},
			result: Result{State: ResultRetry, ErrorMessage: "slow down"},
			want:   transition{State: StateQueued, Attempt: 1, NotBefore: later(30 * time.Second), Message: "slow down"},
		},
		{
			name:   "retry counted with retryAfter replaces the backoff",
			task:   lockedTask{Attempt: 1, Policy: retrying},
			result: Result{State: ResultRetry, ErrorMessage: "slow down", RetryAfter: &fortyFive},
			want:   transition{State: StateQueued, Attempt: 1, NotBefore: later(45 * time.Second), Message: "slow down"},
		},
		{
			name:   "retry counted on the last attempt fails",
			task:   lockedTask{Attempt: 3, Policy: retrying},
			result: Result{State: ResultRetry, ErrorMessage: "slow down", RetryAfter: &fortyFive},
			want:   transition{State: StateFailed, Attempt: 3, Message: "slow down"},
		},
		{
			name:   "retry uncounted gives the attempt back",
			task:   lockedTask{Attempt: 3, Policy: retrying},
			result: Result{State: ResultRetry, ErrorMessage: "slow down", Uncounted: true, RetryAfter: &fortyFive},
			want:   transition{State: StateQueued, Attempt: 2, NotBefore: later(45 * time.Second), Message: "slow down"},
		},
		{
			name:   "retry uncounted without retryAfter is claimable at once",
			task:   lockedTask{Attempt: 1, Policy: retrying},
			result: Result{State: ResultRetry, ErrorMessage: "slow down", Uncounted: true},
			want:   transition{State: StateQueued, Attempt: 0, Message: "slow down"},
		},
		{
			name:   "pauseStage waits for the pause end and gives the attempt back",
			task:   lockedTask{Attempt: 2, Policy: retrying, PausedUntil: &pauseEnd},
			result: Result{State: ResultRetry, ErrorMessage: "throttled", PauseStage: true, Uncounted: true},
			want:   transition{State: StateQueued, Attempt: 1, NotBefore: &pauseEnd, Message: "throttled"},
		},
		{
			name:   "pauseStage with a later retryAfter waits for the retryAfter",
			task:   lockedTask{Attempt: 1, Policy: retrying, PausedUntil: &pauseEnd},
			result: Result{State: ResultRetry, ErrorMessage: "throttled", PauseStage: true, Uncounted: true, RetryAfter: &fiveMinutes},
			want:   transition{State: StateQueued, Attempt: 0, NotBefore: later(5 * time.Minute), Message: "throttled"},
		},
		{
			name:   "pauseStage without a pause is claimable at once",
			task:   lockedTask{Attempt: 1, Policy: retrying},
			result: Result{State: ResultRetry, ErrorMessage: "throttled", PauseStage: true, Uncounted: true},
			want:   transition{State: StateQueued, Attempt: 0, Message: "throttled"},
		},
		{
			name:   "pauseStage never counts the delivery even when countAttempt is true",
			task:   lockedTask{Attempt: 3, Policy: retrying},
			result: Result{State: ResultRetry, ErrorMessage: "throttled", PauseStage: true},
			want:   transition{State: StateQueued, Attempt: 2, Message: "throttled"},
		},
		{
			name:   "failed without policy",
			task:   lockedTask{Attempt: 1, Policy: Policy{MaxAttempts: 1}},
			result: failed,
			want:   transition{State: StateFailed, Attempt: 1, Message: "boom"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := settle(tt.task, tt.result, now)
			if got.State != tt.want.State || got.Attempt != tt.want.Attempt || got.Message != tt.want.Message ||
				string(got.Output) != string(tt.want.Output) {
				t.Fatalf("settle() = %+v, want %+v", got, tt.want)
			}
			switch {
			case got.NotBefore == nil && tt.want.NotBefore == nil:
			case got.NotBefore == nil || tt.want.NotBefore == nil || !got.NotBefore.Equal(*tt.want.NotBefore):
				t.Fatalf("settle().NotBefore = %v, want %v", got.NotBefore, tt.want.NotBefore)
			}
		})
	}
}
