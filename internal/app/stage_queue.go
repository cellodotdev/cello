package app

import (
	"context"

	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/workers"
)

// stageQueue adapts the workers task queue to the run engine, so that
// internal/pipelines does not import internal/workers.
type stageQueue struct {
	store *workers.Store
}

var (
	_ pipelines.StageQueue        = stageQueue{}
	_ pipelines.RunTasks          = stageQueue{}
	_ pipelines.RunPayloads       = stageQueue{}
	_ pipelines.RunTaskReader     = stageQueue{}
	_ pipelines.QueueReader       = stageQueue{}
	_ pipelines.DemandReader      = stageQueue{}
	_ pipelines.StageStatusReader = stageQueue{}
)

func (q stageQueue) EnqueueStage(ctx context.Context, b pipelines.StageBatch) error {
	inputs := make([]workers.Payload, len(b.Inputs))
	for i, in := range b.Inputs {
		inputs[i] = workers.Payload(in)
	}
	return q.store.EnqueueStage(ctx, workers.StageBatch{
		RunID:      b.RunID,
		StageIndex: b.StageIndex,
		Name:       b.TaskName,
		Namespace:  b.Namespace,
		Pipeline:   b.Pipeline,
		Priority:   b.Priority,
		Policy:     workers.Policy(b.Policy),
		Inputs:     inputs,

		Traceparent: b.Traceparent,
		Tracestate:  b.Tracestate,
	})
}

func (q stageQueue) CancelRunTasks(ctx context.Context, runID string) error {
	return q.store.CancelRunTasks(ctx, runID)
}

func (q stageQueue) RequeueFailedStage(ctx context.Context, runID string, stageIndex int, stageTraceparent string) (int, error) {
	return q.store.RequeueFailedStage(ctx, runID, stageIndex, stageTraceparent)
}

func (q stageQueue) CountAvailableWorkers(ctx context.Context, namespace, pipeline, taskName string) (int, error) {
	return q.store.CountAvailableWorkers(ctx, namespace, pipeline, taskName)
}

func (q stageQueue) StageDemand(ctx context.Context) ([]pipelines.StageDemand, error) {
	demand, err := q.store.StageDemand(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]pipelines.StageDemand, len(demand))
	for i, d := range demand {
		out[i] = pipelines.StageDemand{Namespace: d.Namespace, Pipeline: d.Pipeline, Stage: d.Name, Queued: d.Queued, Assigned: d.Assigned}
	}
	return out, nil
}

func (q stageQueue) ActiveTasksByWorker(ctx context.Context, names []string) (map[string]int, error) {
	return q.store.ActiveTasksByWorker(ctx, names)
}

func (q stageQueue) ActivePauses(ctx context.Context) ([]pipelines.QueuePause, error) {
	pauses, err := q.store.ActivePauses(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]pipelines.QueuePause, len(pauses))
	for i, p := range pauses {
		out[i] = pipelines.QueuePause(p)
	}
	return out, nil
}

func (q stageQueue) StageProgress(ctx context.Context, runID string, stageIndex int) (pipelines.StageProgress, error) {
	p, err := q.store.StageProgress(ctx, runID, stageIndex)
	return pipelines.StageProgress(p), err
}

func (q stageQueue) StageOutputs(ctx context.Context, runID string, stageIndex int) ([]pipelines.Payload, error) {
	outputs, err := q.store.StageOutputs(ctx, runID, stageIndex)
	if err != nil {
		return nil, err
	}
	out := make([]pipelines.Payload, len(outputs))
	for i, o := range outputs {
		out[i] = pipelines.Payload(o)
	}
	return out, nil
}

func (q stageQueue) RunPayloadRefs(ctx context.Context, runIDs []string) ([]string, error) {
	return q.store.RunPayloadRefs(ctx, runIDs)
}

func (q stageQueue) StageTaskCounts(ctx context.Context, runID string) ([]pipelines.StageTaskCount, error) {
	counts, err := q.store.StageTaskCounts(ctx, runID)
	if err != nil {
		return nil, err
	}
	out := make([]pipelines.StageTaskCount, len(counts))
	for i, c := range counts {
		out[i] = pipelines.StageTaskCount(c)
	}
	return out, nil
}

func (q stageQueue) ListRunTasks(ctx context.Context, runID string, f pipelines.RunTaskFilter) ([]pipelines.RunTask, bool, error) {
	filter := workers.RunTaskFilter{StageIndex: f.StageIndex, State: f.State, Limit: f.Limit}
	if f.After != nil {
		after := workers.TaskPosition(*f.After)
		filter.After = &after
	}
	tasks, more, err := q.store.ListRunTasks(ctx, runID, filter)
	if err != nil {
		return nil, false, err
	}
	out := make([]pipelines.RunTask, len(tasks))
	for i, t := range tasks {
		out[i] = pipelines.RunTask(t)
	}
	return out, more, nil
}

func (q stageQueue) QueueStats(ctx context.Context, namespace string) ([]pipelines.QueueStat, error) {
	stats, err := q.store.QueueStats(ctx, namespace)
	if err != nil {
		return nil, err
	}
	out := make([]pipelines.QueueStat, len(stats))
	for i, st := range stats {
		out[i] = pipelines.QueueStat(st)
	}
	return out, nil
}
