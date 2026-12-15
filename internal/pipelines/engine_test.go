package pipelines

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

type startCall struct {
	pipelineID      string
	scheduledAt     time.Time
	next            time.Time
	allowConcurrent bool
	timeout         time.Duration
}

type enqueueCall struct {
	runID      string
	stageIndex int
	taskName   string
	inputs     []string
}

type finishCall struct {
	runID, state, message string
}

type advanceCall struct {
	runID     string
	fromStage int
}

type fakeRuns struct {
	due      []Pipeline
	running  []Run
	started  []startCall
	startID  string
	finished []finishCall
	advanced []advanceCall

	finishMissed      bool          // FinishRun reports that the run had already ended
	startTraceparents []string      // traceparent passed to each StartRun
	emptyStages       []advanceCall // stages recorded as completed without tasks

	finishedFailed []int // failedTasks passed to each FinishRun
	advancedFailed []int // failedTasks passed to each AdvanceRun

	dueErr       error // DuePipelines fails with it
	runningCalls int   // RunningRuns calls
}

func (f *fakeRuns) DuePipelines(context.Context, time.Time) ([]Pipeline, error) {
	return f.due, f.dueErr
}

func (f *fakeRuns) StartRun(_ context.Context, id string, scheduledAt, next time.Time, allow bool, timeout time.Duration, traceparent string) (string, bool, error) {
	f.started = append(f.started, startCall{id, scheduledAt, next, allow, timeout})
	f.startTraceparents = append(f.startTraceparents, traceparent)
	return f.startID, true, nil
}

func (f *fakeRuns) RunningRuns(context.Context) ([]Run, error) {
	f.runningCalls++
	return f.running, nil
}

func (f *fakeRuns) AdvanceRun(_ context.Context, runID string, from, failedTasks int) error {
	f.advanced = append(f.advanced, advanceCall{runID, from})
	f.advancedFailed = append(f.advancedFailed, failedTasks)
	return nil
}

func (f *fakeRuns) FinishRun(_ context.Context, runID, state, message string, failedTasks int) (bool, error) {
	f.finished = append(f.finished, finishCall{runID, state, message})
	f.finishedFailed = append(f.finishedFailed, failedTasks)
	return !f.finishMissed, nil
}

func (f *fakeRuns) RecordEmptyStage(_ context.Context, runID string, stageIndex int, _ string) error {
	f.emptyStages = append(f.emptyStages, advanceCall{runID, stageIndex})
	return nil
}

// testTask is the state of one task in fakeQueue.
type testTask struct {
	Succeeded    bool
	Failed       bool
	Cancelled    bool
	Output       json.RawMessage // when Succeeded
	OutputRef    string          // when Succeeded: the output is in object storage
	ErrorMessage string          // when Failed
}

type fakeQueue struct {
	tasks        map[string][]testTask // key "runID/stageIndex"
	available    int
	enqueued     []enqueueCall
	batches      []StageBatch
	cancelled    []string // run ids whose tasks were cancelled
	outputsCalls int
}

func (f *fakeQueue) EnqueueStage(_ context.Context, b StageBatch) error {
	f.batches = append(f.batches, b)
	call := enqueueCall{runID: b.RunID, stageIndex: b.StageIndex, taskName: b.TaskName}
	for _, in := range b.Inputs {
		if in.Ref != "" {
			call.inputs = append(call.inputs, "ref:"+in.Ref)
			continue
		}
		call.inputs = append(call.inputs, string(in.Inline))
	}
	f.enqueued = append(f.enqueued, call)
	return nil
}

func (f *fakeQueue) StageProgress(_ context.Context, runID string, stageIndex int) (StageProgress, error) {
	var p StageProgress
	for _, t := range f.tasks[fmt.Sprintf("%s/%d", runID, stageIndex)] {
		p.Total++
		if t.Succeeded {
			p.Succeeded++
		}
		if t.Cancelled {
			p.Cancelled++
		}
		if t.Failed {
			if p.Failed == 0 {
				p.FirstError = t.ErrorMessage
			}
			p.Failed++
		}
	}
	return p, nil
}

func (f *fakeQueue) CancelRunTasks(_ context.Context, runID string) error {
	f.cancelled = append(f.cancelled, runID)
	return nil
}

func (f *fakeQueue) StageOutputs(_ context.Context, runID string, stageIndex int) ([]Payload, error) {
	f.outputsCalls++
	var out []Payload
	for _, t := range f.tasks[fmt.Sprintf("%s/%d", runID, stageIndex)] {
		if t.Succeeded {
			out = append(out, Payload{Inline: t.Output, Ref: t.OutputRef})
		}
	}
	return out, nil
}

func (f *fakeQueue) CountAvailableWorkers(context.Context, string, string, string) (int, error) {
	return f.available, nil
}

func succeeded(output string) testTask {
	return testTask{Succeeded: true, Output: json.RawMessage(output)}
}

var discoveryStages = []v1alpha1.Stage{
	{Name: "fetch-products", Image: "x"},
	{Name: "extract-prices", Image: "x", FanOut: v1alpha1.FanOutPerAvailableWorker},
}

func newTestEngine(runs *fakeRuns, queue *fakeQueue, now time.Time) *Engine {
	return NewEngine(EngineConfig{Runs: runs, Queue: queue, InlineLimit: 1 << 20, Interval: time.Second, Now: func() time.Time { return now }, Log: slog.New(slog.DiscardHandler)})
}

func TestTickStartsDueRun(t *testing.T) {
	scheduled := time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC)
	now := scheduled.Add(500 * time.Millisecond)
	tests := []struct {
		name   string
		policy string
		want   bool
	}{
		{"default forbids", "", false},
		{"Forbid", "Forbid", false},
		{"Allow", "Allow", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := fmt.Sprintf(`{"schedule":"*/3 * * * *","concurrencyPolicy":%q,"stages":[]}`, tt.policy)
			runs := &fakeRuns{due: []Pipeline{{ID: "p1", Namespace: "ns", Name: "n", Spec: json.RawMessage(spec), NextRunAt: &scheduled}}}
			newTestEngine(runs, &fakeQueue{}, now).Tick(t.Context())

			want := []startCall{{"p1", scheduled, scheduled.Add(3 * time.Minute), tt.want, 0}}
			if !reflect.DeepEqual(runs.started, want) {
				t.Fatalf("StartRun calls = %+v, want %+v", runs.started, want)
			}
		})
	}
}

func TestTickPassesRunTimeoutToStartRun(t *testing.T) {
	scheduled := time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC)
	spec := `{"schedule":"*/3 * * * *","runTimeout":"90s","stages":[]}`
	runs := &fakeRuns{due: []Pipeline{{ID: "p1", Spec: json.RawMessage(spec), NextRunAt: &scheduled}}}
	newTestEngine(runs, &fakeQueue{}, scheduled).Tick(t.Context())

	if len(runs.started) != 1 || runs.started[0].timeout != 90*time.Second {
		t.Fatalf("StartRun calls = %+v, want one with timeout 90s", runs.started)
	}
}

func TestTickEnforcesRunDeadline(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name     string
		deadline *time.Time
		want     bool
	}{
		{"no deadline", nil, false},
		{"deadline ahead", ptr(now.Add(time.Second)), false},
		{"deadline reached", ptr(now), true},
		{"deadline passed", ptr(now.Add(-time.Hour)), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runs := &fakeRuns{running: []Run{{ID: "r1", Stages: discoveryStages, Deadline: tt.deadline}}}
			queue := &fakeQueue{}
			newTestEngine(runs, queue, now).Tick(t.Context())

			timedOut := len(runs.finished) == 1 && runs.finished[0] == finishCall{"r1", RunFailed, "run timeout"}
			if timedOut != tt.want {
				t.Fatalf("finished = %+v, want run timeout: %v", runs.finished, tt.want)
			}
			if timedOut && (len(queue.cancelled) != 1 || len(queue.batches) != 0) {
				t.Fatalf("cancelled = %v, batches = %+v; want the tasks cancelled and nothing queued", queue.cancelled, queue.batches)
			}
			if !timedOut && len(queue.batches) != 1 {
				t.Fatalf("batches = %+v, want the first stage queued", queue.batches)
			}
		})
	}
}

func TestTickQueuesFirstStage(t *testing.T) {
	input := `{"template":"welcome","email":"ada@example.com"}`
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: discoveryStages, Input: json.RawMessage(input)}}}
	queue := &fakeQueue{}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	want := []enqueueCall{{"r1", 0, "fetch-products", []string{input}}}
	if !reflect.DeepEqual(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
	}
}

func TestTickFansOutPerAvailableWorker(t *testing.T) {
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: discoveryStages}}}
	queue := &fakeQueue{
		available: 5,
		tasks:     map[string][]testTask{"r1/0": {succeeded(`[1,2,3,4,5,6,7,8,9,10]`)}},
	}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	if want := []advanceCall{{"r1", 0}}; !reflect.DeepEqual(runs.advanced, want) {
		t.Fatalf("advanced = %+v, want %+v", runs.advanced, want)
	}
	want := []enqueueCall{{"r1", 1, "extract-prices", []string{"[1,2]", "[3,4]", "[5,6]", "[7,8]", "[9,10]"}}}
	if !reflect.DeepEqual(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
	}
}

func TestTickFansOutPerAvailableWorkerWithWorkerBounds(t *testing.T) {
	stages := []v1alpha1.Stage{
		{Name: "fetch", Image: "x"},
		{Name: "score", Image: "x", FanOut: v1alpha1.FanOutPerAvailableWorker, Worker: &v1alpha1.StageWorker{
			Replicas: &v1alpha1.WorkerReplicas{Min: 0, Max: 10}, Capacity: ptr(int32(4)),
		}},
	}
	items := make([]string, 100)
	for i := range items {
		items[i] = fmt.Sprint(i)
	}
	tests := []struct {
		name   string
		output string
		want   int
		first  string
	}{
		{"batches for replicas.max × capacity", "[" + strings.Join(items, ",") + "]", 40, "[0,1,2]"},
		{"empty input is one empty batch", "[]", 1, "[]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages}}}
			// No worker is registered: the stage has scaled to zero, and a count of workers would plan for none.
			queue := &fakeQueue{available: 0, tasks: map[string][]testTask{"r1/0": {succeeded(tt.output)}}}
			newTestEngine(runs, queue, time.Now()).Tick(t.Context())

			if len(queue.enqueued) != 1 || len(queue.enqueued[0].inputs) != tt.want || queue.enqueued[0].inputs[0] != tt.first {
				t.Fatalf("enqueued = %+v, want one stage with %d inputs starting %s", queue.enqueued, tt.want, tt.first)
			}
		})
	}
}

func TestTickFailsRunOnNonArrayBeforeFanOut(t *testing.T) {
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: discoveryStages}}}
	queue := &fakeQueue{available: 5, tasks: map[string][]testTask{"r1/0": {succeeded(`{"a":1}`)}}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	want := []finishCall{{"r1", RunFailed, "stage extract-prices: output of stage fetch-products is not a JSON array"}}
	if !reflect.DeepEqual(runs.finished, want) {
		t.Fatalf("finished = %+v, want %+v", runs.finished, want)
	}
	if len(queue.enqueued) != 0 {
		t.Fatalf("enqueued = %+v, want none", queue.enqueued)
	}
}

func perItem(batchSize *int32) v1alpha1.Stage {
	return v1alpha1.Stage{Name: "score", Image: "x", FanOut: v1alpha1.FanOutPerItem, BatchSize: batchSize}
}

func TestTickFansOutPerItem(t *testing.T) {
	items := make([]string, 10)
	for i := range items {
		items[i] = fmt.Sprint(i)
	}
	array := "[" + strings.Join(items, ",") + "]"
	tests := []struct {
		name      string
		batchSize *int32
		want      []string
	}{
		{"default batch size is 1", nil, []string{"[0]", "[1]", "[2]", "[3]", "[4]", "[5]", "[6]", "[7]", "[8]", "[9]"}},
		{"batch size 1", ptr(int32(1)), []string{"[0]", "[1]", "[2]", "[3]", "[4]", "[5]", "[6]", "[7]", "[8]", "[9]"}},
		{"batch size 3 leaves a short last batch", ptr(int32(3)), []string{"[0,1,2]", "[3,4,5]", "[6,7,8]", "[9]"}},
		{"batch size above the item count", ptr(int32(500)), []string{array}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stages := []v1alpha1.Stage{{Name: "load", Image: "x"}, perItem(tt.batchSize)}
			runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages}}}
			queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {succeeded(array)}}}
			newTestEngine(runs, queue, time.Now()).Tick(t.Context())

			want := []enqueueCall{{"r1", 1, "score", tt.want}}
			if !reflect.DeepEqual(queue.enqueued, want) {
				t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
			}
		})
	}
}

func TestTickPerItemConcatenatesOutputsOfFanOutStage(t *testing.T) {
	stages := []v1alpha1.Stage{{Name: "load", Image: "x"}, perItem(nil), perItem(ptr(int32(2)))}
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages, StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{
		"r1/0": {succeeded(`[1,2]`)},
		"r1/1": {succeeded(`["a"]`), succeeded(`["b"]`), succeeded(`["c"]`)},
	}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	want := []enqueueCall{{"r1", 2, "score", []string{`["a","b"]`, `["c"]`}}}
	if !reflect.DeepEqual(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
	}
}

func TestTickPerItemFailsRunOnNonArray(t *testing.T) {
	stages := []v1alpha1.Stage{{Name: "load", Image: "x"}, perItem(nil)}
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages}}}
	queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {succeeded(`{"a":1}`)}}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	want := []finishCall{{"r1", RunFailed, "stage score: output of stage load is not a JSON array"}}
	if !reflect.DeepEqual(runs.finished, want) || len(queue.enqueued) != 0 {
		t.Fatalf("finished = %+v, enqueued = %+v", runs.finished, queue.enqueued)
	}
}

func TestTickEmptyPerItemStage(t *testing.T) {
	t.Run("completes the stage and the next stage receives an empty array", func(t *testing.T) {
		stages := []v1alpha1.Stage{{Name: "load", Image: "x"}, perItem(nil), {Name: "report", Image: "x"}}
		runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages}}}
		queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {succeeded(`[]`)}}}
		newTestEngine(runs, queue, time.Now()).Tick(t.Context())

		if want := []advanceCall{{"r1", 0}, {"r1", 1}}; !reflect.DeepEqual(runs.advanced, want) {
			t.Fatalf("advanced = %+v, want %+v", runs.advanced, want)
		}
		want := []enqueueCall{{"r1", 2, "report", []string{`[]`}}}
		if !reflect.DeepEqual(queue.enqueued, want) {
			t.Fatalf("enqueued = %+v, want only the report stage with []", queue.enqueued)
		}
		if want := []advanceCall{{"r1", 1}}; !reflect.DeepEqual(runs.emptyStages, want) {
			t.Fatalf("empty stages recorded = %+v, want %+v", runs.emptyStages, want)
		}
	})

	t.Run("a following fan-out stage is empty too and the run succeeds", func(t *testing.T) {
		stages := []v1alpha1.Stage{{Name: "load", Image: "x"}, perItem(nil), perItem(nil)}
		runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages}}}
		queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {succeeded(`[]`)}}}
		newTestEngine(runs, queue, time.Now()).Tick(t.Context())

		if len(queue.enqueued) != 0 {
			t.Fatalf("enqueued = %+v, want none", queue.enqueued)
		}
		if want := []finishCall{{"r1", RunSucceeded, ""}}; !reflect.DeepEqual(runs.finished, want) {
			t.Fatalf("finished = %+v, want %+v", runs.finished, want)
		}
		if want := []advanceCall{{"r1", 1}, {"r1", 2}}; !reflect.DeepEqual(runs.emptyStages, want) {
			t.Fatalf("empty stages recorded = %+v, want %+v", runs.emptyStages, want)
		}
	})
}

func TestTickFansInAfterFanOutStage(t *testing.T) {
	stages := append(append([]v1alpha1.Stage{}, discoveryStages...), v1alpha1.Stage{Name: "report", Image: "x"})
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages, StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{
		"r1/0": {succeeded(`[1,2,3,4]`)},
		"r1/1": {succeeded(`["a"]`), succeeded(`["b"]`)},
	}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	want := []enqueueCall{{"r1", 2, "report", []string{`[["a"],["b"]]`}}}
	if !reflect.DeepEqual(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
	}
}

func TestTickPlainStagePassesOutputThrough(t *testing.T) {
	stages := []v1alpha1.Stage{{Name: "a", Image: "x"}, {Name: "b", Image: "x"}}
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages}}}
	queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {succeeded(`{"k":"v"}`)}}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	want := []enqueueCall{{"r1", 1, "b", []string{`{"k":"v"}`}}}
	if !reflect.DeepEqual(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
	}
}

func TestTickWaitsForRunningTasks(t *testing.T) {
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: discoveryStages, StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{
		"r1/1": {succeeded(`[]`), {}},
	}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	if len(runs.finished)+len(runs.advanced)+len(queue.enqueued) != 0 {
		t.Fatalf("engine acted on an unfinished stage: %+v %+v %+v", runs.finished, runs.advanced, queue.enqueued)
	}
}

func TestTickWithOpenTasksReadsNoOutputs(t *testing.T) {
	stages := append(append([]v1alpha1.Stage{}, discoveryStages...), v1alpha1.Stage{Name: "report", Image: "x"})
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages, StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{"r1/1": {succeeded(`[]`), {}}}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	if queue.outputsCalls != 0 {
		t.Fatalf("StageOutputs calls = %d, want 0 while tasks are open", queue.outputsCalls)
	}
}

func TestWakeRunsPassBeforeInterval(t *testing.T) {
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: discoveryStages}}}
	queue := &safeQueue{fakeQueue: &fakeQueue{}, enqueued: make(chan struct{}, 1)}
	e := NewEngine(EngineConfig{Runs: runs, Queue: queue, InlineLimit: 1 << 20, Interval: time.Hour, Now: time.Now, Log: slog.New(slog.DiscardHandler)})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.Start(ctx) }()
	e.Wake()
	select {
	case <-queue.enqueued:
	case <-time.After(time.Second):
		t.Fatal("no pass within 1s of Wake with a 1h interval")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

// safeQueue signals the first EnqueueStage so a test can wait for an engine pass running in another goroutine.
type safeQueue struct {
	*fakeQueue
	enqueued chan struct{}
}

func (q *safeQueue) EnqueueStage(ctx context.Context, b StageBatch) error {
	select {
	case q.enqueued <- struct{}{}:
	default:
	}
	return q.fakeQueue.EnqueueStage(ctx, b)
}

func TestPolicyOf(t *testing.T) {
	tests := []struct {
		name    string
		stage   v1alpha1.Stage
		want    TaskPolicy
		wantErr bool
	}{
		{name: "no retry", stage: v1alpha1.Stage{}, want: TaskPolicy{MaxAttempts: 1}},
		{
			name:  "rate limit with pause",
			stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Max: ptr(int32(1000)), Period: "1s", Pause: &v1alpha1.RateLimitPause{Initial: "30s", Max: "5m"}}},
			want:  TaskPolicy{MaxAttempts: 1, RateMax: 1000, RatePeriod: time.Second, PauseInitial: 30 * time.Second, PauseMax: 5 * time.Minute},
		},
		{name: "pause only", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Pause: &v1alpha1.RateLimitPause{Initial: "1m", Max: "1m"}}}, want: TaskPolicy{MaxAttempts: 1, PauseInitial: time.Minute, PauseMax: time.Minute}},
		{name: "bad pause duration", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Pause: &v1alpha1.RateLimitPause{Initial: "soon", Max: "1m"}}}, wantErr: true},
		{name: "max parallel", stage: v1alpha1.Stage{MaxParallel: ptr(int32(4))}, want: TaskPolicy{MaxAttempts: 1, MaxParallel: 4}},
		{name: "timeout only", stage: v1alpha1.Stage{Timeout: "2m"}, want: TaskPolicy{MaxAttempts: 1, Timeout: 2 * time.Minute}},
		{name: "bad timeout", stage: v1alpha1.Stage{Timeout: "soon"}, wantErr: true},
		{name: "retry without backoff", stage: v1alpha1.Stage{Retry: &v1alpha1.Retry{MaxAttempts: 4}}, want: TaskPolicy{MaxAttempts: 4}},
		{
			name: "exponential with cap",
			stage: v1alpha1.Stage{Retry: &v1alpha1.Retry{MaxAttempts: 3, Backoff: &v1alpha1.Backoff{
				Type: v1alpha1.BackoffExponential, Initial: "30s", Max: "10m"}}},
			want: TaskPolicy{MaxAttempts: 3, BackoffType: "Exponential", BackoffInitial: 30 * time.Second, BackoffMax: 10 * time.Minute},
		},
		{
			name: "fixed",
			stage: v1alpha1.Stage{Retry: &v1alpha1.Retry{MaxAttempts: 2, Backoff: &v1alpha1.Backoff{
				Type: v1alpha1.BackoffFixed, Initial: "5s"}}},
			want: TaskPolicy{MaxAttempts: 2, BackoffType: "Fixed", BackoffInitial: 5 * time.Second},
		},
		{
			name: "bad duration",
			stage: v1alpha1.Stage{Retry: &v1alpha1.Retry{MaxAttempts: 2, Backoff: &v1alpha1.Backoff{
				Type: v1alpha1.BackoffFixed, Initial: "soon"}}},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := policyOf(tt.stage)
			if (err != nil) != tt.wantErr {
				t.Fatalf("policyOf() error = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("policyOf() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestTickQueuesStageWithPolicy(t *testing.T) {
	stages := []v1alpha1.Stage{{Name: "a", Image: "x", Retry: &v1alpha1.Retry{MaxAttempts: 3}}}
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages}}}
	queue := &fakeQueue{}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	if len(queue.batches) != 1 || queue.batches[0].Policy.MaxAttempts != 3 {
		t.Fatalf("batches = %+v, want one with MaxAttempts 3", queue.batches)
	}
}

func TestTickQueuesStageWithRunPriority(t *testing.T) {
	stages := []v1alpha1.Stage{{Name: "a", Image: "x"}}
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages, Priority: 10}}}
	queue := &fakeQueue{}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	if len(queue.batches) != 1 || queue.batches[0].Priority != 10 {
		t.Fatalf("batches = %+v, want one with priority 10", queue.batches)
	}
}

func TestTickFailsRunOnUnparsablePolicy(t *testing.T) {
	stages := []v1alpha1.Stage{{Name: "a", Image: "x", Retry: &v1alpha1.Retry{MaxAttempts: 3,
		Backoff: &v1alpha1.Backoff{Type: v1alpha1.BackoffFixed, Initial: "soon"}}}}
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages}}}
	queue := &fakeQueue{}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	if len(runs.finished) != 1 || runs.finished[0].state != RunFailed || len(queue.batches) != 0 {
		t.Fatalf("finished = %+v, batches = %+v; want one failed run and no tasks", runs.finished, queue.batches)
	}
}

func TestTickCancelsTasksOfFailedRun(t *testing.T) {
	tests := []struct {
		name        string
		tasks       []testTask
		wantMessage string
		wantCancel  bool
	}{
		{"failed task", []testTask{succeeded(`[]`), {Failed: true, ErrorMessage: "boom"}}, "stage extract-prices: boom", true},
		{"cancelled task", []testTask{succeeded(`[]`), {Cancelled: true}}, "stage extract-prices: task cancelled", true},
		{"succeeded run", []testTask{succeeded(`[]`)}, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runs := &fakeRuns{running: []Run{{ID: "r1", Stages: discoveryStages, StageIndex: 1}}}
			queue := &fakeQueue{tasks: map[string][]testTask{"r1/1": tt.tasks}}
			newTestEngine(runs, queue, time.Now()).Tick(t.Context())

			if len(runs.finished) != 1 || runs.finished[0].message != tt.wantMessage {
				t.Fatalf("finished = %+v, want message %q", runs.finished, tt.wantMessage)
			}
			if got := len(queue.cancelled) == 1; got != tt.wantCancel {
				t.Fatalf("CancelRunTasks calls = %v, want a call: %v", queue.cancelled, tt.wantCancel)
			}
		})
	}
}

func TestTickFinishesRun(t *testing.T) {
	tests := []struct {
		name  string
		tasks []testTask
		want  finishCall
	}{
		{"failed task", []testTask{succeeded(`[]`), {Failed: true, ErrorMessage: "boom"}}, finishCall{"r1", RunFailed, "stage extract-prices: boom"}},
		{"all succeeded", []testTask{succeeded(`[]`), succeeded(`[]`)}, finishCall{"r1", RunSucceeded, ""}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runs := &fakeRuns{running: []Run{{ID: "r1", Stages: discoveryStages, StageIndex: 1}}}
			queue := &fakeQueue{tasks: map[string][]testTask{"r1/1": tt.tasks}}
			newTestEngine(runs, queue, time.Now()).Tick(t.Context())

			if want := []finishCall{tt.want}; !reflect.DeepEqual(runs.finished, want) {
				t.Fatalf("finished = %+v, want %+v", runs.finished, want)
			}
		})
	}
}

func TestJudge(t *testing.T) {
	cont := func(maxFailedPercent *int32) v1alpha1.Stage {
		return v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, FailurePolicy: v1alpha1.FailContinue, MaxFailedPercent: maxFailedPercent}
	}
	failFast := v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, FailurePolicy: v1alpha1.FailFast}
	tests := []struct {
		name        string
		stage       v1alpha1.Stage
		progress    StageProgress
		wantDone    bool
		wantFailure string
	}{
		{"absent policy waits for open tasks", v1alpha1.Stage{}, StageProgress{Total: 2, Succeeded: 1}, false, ""},
		{"absent policy is done when all succeeded", v1alpha1.Stage{}, StageProgress{Total: 2, Succeeded: 2}, true, ""},
		{"absent policy fails on the first failure", v1alpha1.Stage{}, StageProgress{Total: 3, Failed: 1, FirstError: "boom"}, false, "boom"},
		{"FailFast fails with open tasks left", failFast, StageProgress{Total: 100, Succeeded: 10, Failed: 1, FirstError: "boom"}, false, "boom"},
		{"cancelled task fails the run", failFast, StageProgress{Total: 3, Succeeded: 1, Cancelled: 1}, false, "task cancelled"},
		{"cancelled task fails a Continue stage", cont(nil), StageProgress{Total: 3, Succeeded: 1, Cancelled: 1}, false, "task cancelled"},
		{"Continue waits for open tasks even above the limit", cont(ptr(int32(2))), StageProgress{Total: 100, Succeeded: 90, Failed: 5}, false, ""},
		{"Continue 3 of 100 with limit 2 fails", cont(ptr(int32(2))), StageProgress{Total: 100, Succeeded: 97, Failed: 3, FirstError: "x"}, false, "3 of 100 tasks failed (limit 2%)"},
		{"Continue 2 of 100 with limit 2 passes", cont(ptr(int32(2))), StageProgress{Total: 100, Succeeded: 98, Failed: 2}, true, ""},
		{"Continue 1 of 3 with limit 33 fails", cont(ptr(int32(33))), StageProgress{Total: 3, Succeeded: 2, Failed: 1}, false, "1 of 3 tasks failed (limit 33%)"},
		{"Continue limit 0 tolerates no failure", cont(ptr(int32(0))), StageProgress{Total: 4, Succeeded: 3, Failed: 1}, false, "1 of 4 tasks failed (limit 0%)"},
		{"Continue default limit tolerates every failure", cont(nil), StageProgress{Total: 4, Failed: 4}, true, ""},
		{"Continue with every task succeeded", cont(ptr(int32(0))), StageProgress{Total: 4, Succeeded: 4}, true, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			done, failure, _ := judge(tt.stage, tt.progress)
			if done != tt.wantDone || failure != tt.wantFailure {
				t.Fatalf("judge() = %v, %q; want %v, %q", done, failure, tt.wantDone, tt.wantFailure)
			}
		})
	}
}

func TestJudgeReasonHasNoWorkerText(t *testing.T) {
	progress := StageProgress{Total: 3, Failed: 1, FirstError: "cannot parse alice@example.com"}
	_, failure, reason := judge(v1alpha1.Stage{}, progress)
	if failure != progress.FirstError {
		t.Errorf("failure = %q, want the worker's error", failure)
	}
	if strings.Contains(reason, "alice") || reason == "" {
		t.Errorf("reason = %q, want a failure text without the worker's error", reason)
	}
}

func TestTickCountsFailedTasks(t *testing.T) {
	stages := []v1alpha1.Stage{
		{Name: "load", Image: "x"},
		{Name: "score", Image: "x", FanOut: v1alpha1.FanOutPerItem, FailurePolicy: v1alpha1.FailContinue},
		{Name: "report", Image: "x"},
	}
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages, StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{
		"r1/0": {succeeded(`[1,2,3]`)},
		"r1/1": {succeeded(`"a"`), {Failed: true, ErrorMessage: "boom"}, succeeded(`"c"`), {Failed: true, ErrorMessage: "bang"}},
	}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	if !reflect.DeepEqual(runs.advancedFailed, []int{2}) {
		t.Fatalf("AdvanceRun failedTasks = %v, want [2]", runs.advancedFailed)
	}
	want := []enqueueCall{{"r1", 2, "report", []string{`["a","c"]`}}}
	if !reflect.DeepEqual(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want only the two successful outputs", queue.enqueued)
	}
}

func TestSplitBatches(t *testing.T) {
	tests := []struct {
		items, workers int
		want           []int
	}{
		{10, 5, []int{2, 2, 2, 2, 2}},
		{10, 3, []int{4, 3, 3}},
		{3, 5, []int{1, 1, 1}},
		{10, 0, []int{10}},
		{0, 5, []int{0}},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d items %d workers", tt.items, tt.workers), func(t *testing.T) {
			items := make([]json.RawMessage, tt.items)
			for i := range items {
				items[i] = json.RawMessage(fmt.Sprint(i))
			}
			batches := splitBatches(items, tt.workers)
			var sizes []int
			var joined []json.RawMessage
			for _, b := range batches {
				var batch []json.RawMessage
				if err := json.Unmarshal(b, &batch); err != nil || b[0] != '[' {
					t.Fatalf("batch %s is not a JSON array: %v", b, err)
				}
				sizes = append(sizes, len(batch))
				joined = append(joined, batch...)
			}
			if !reflect.DeepEqual(sizes, tt.want) {
				t.Fatalf("sizes = %v, want %v", sizes, tt.want)
			}
			if tt.items > 0 && !reflect.DeepEqual(joined, items) {
				t.Fatalf("batches reorder items: %s", joined)
			}
		})
	}
}
