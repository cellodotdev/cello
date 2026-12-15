package pipelines

import (
	"context"
	"log/slog"
	"slices"
	"time"
)

// RunPruner finds and deletes finished runs. *Store implements it.
type RunPruner interface {
	PrunableRuns(ctx context.Context, cutoff *time.Time, limit int) ([]PrunableRun, error)
	DeleteRuns(ctx context.Context, ids []string) (int, error)
}

// RunPayloads tells which objects the tasks of runs reference. internal/app adapts the task queue to it.
type RunPayloads interface {
	// RunPayloadRefs returns the distinct object keys of the inputs and outputs of the runs' tasks.
	RunPayloadRefs(ctx context.Context, runIDs []string) ([]string, error)
}

// Pruner deletes finished runs, with their tasks, that exceed a pipeline's historyLimit or are older than
// the retention age. It runs on the leader only: deleting a run cascades to up to thousands of tasks, so it
// works in batches.
type Pruner struct {
	runs      RunPruner
	tasks     RunPayloads
	payloads  PayloadStore // nil: no objects to delete
	retention time.Duration
	interval  time.Duration
	batch     int
	now       func() time.Time
	log       *slog.Logger
}

// NewPruner returns a Pruner that prunes every interval, at most batch runs per statement.
// A zero retention disables the age rule; historyLimit still applies. With payloads it also deletes the
// objects the pruned runs and their tasks referenced (best effort).
func NewPruner(runs RunPruner, tasks RunPayloads, payloads PayloadStore, retention, interval time.Duration, batch int, now func() time.Time, log *slog.Logger) *Pruner {
	return &Pruner{runs: runs, tasks: tasks, payloads: payloads, retention: retention, interval: interval, batch: batch, now: now, log: log}
}

// Start prunes every interval until ctx is done. It is a controller-runtime manager Runnable.
func (p *Pruner) Start(ctx context.Context) error {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		p.prune(ctx)
	}
}

// NeedLeaderElection reports true: only the leader prunes.
func (*Pruner) NeedLeaderElection() bool { return true }

// prune deletes batches until one comes back short. It logs errors and never returns them: the next
// interval repeats whatever failed.
func (p *Pruner) prune(ctx context.Context) {
	var cutoff *time.Time
	if p.retention > 0 {
		at := p.now().Add(-p.retention)
		cutoff = &at
	}
	total := 0
	for {
		runs, err := p.runs.PrunableRuns(ctx, cutoff, p.batch)
		if err != nil {
			p.logError(ctx, "find prunable runs failed", err)
			break
		}
		ids := make([]string, len(runs))
		for i, run := range runs {
			ids[i] = run.ID
		}
		// The objects are looked up before the rows that reference them are gone.
		keys, err := p.payloadKeys(ctx, runs, ids)
		if err != nil {
			p.logError(ctx, "find payloads of prunable runs failed", err)
			break
		}
		deleted, err := p.runs.DeleteRuns(ctx, ids)
		total += deleted
		if err != nil {
			p.logError(ctx, "delete runs failed", err)
			break
		}
		if deleted == len(ids) {
			p.deletePayloads(ctx, keys)
		} else if len(keys) > 0 {
			// A run came back to life (a retry) between the lookup and the delete; keep every object of the batch.
			p.log.WarnContext(ctx, "kept payloads of a batch with runs that were not deleted", "runs", len(ids), "deleted", deleted)
		}
		if len(ids) < p.batch {
			break
		}
	}
	if total > 0 {
		p.log.InfoContext(ctx, "pruned runs", "count", total)
	}
}

func (p *Pruner) logError(ctx context.Context, msg string, err error) {
	if ctx.Err() == nil {
		p.log.ErrorContext(ctx, msg, "error", err)
	}
}

// payloadKeys returns the distinct object keys the runs and their tasks reference; none without a store.
func (p *Pruner) payloadKeys(ctx context.Context, runs []PrunableRun, ids []string) ([]string, error) {
	if p.payloads == nil || len(runs) == 0 {
		return nil, nil
	}
	refs, err := p.tasks.RunPayloadRefs(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, run := range runs {
		if run.InputRef != "" {
			refs = append(refs, run.InputRef)
		}
	}
	slices.Sort(refs)
	return slices.Compact(refs), nil
}

// deletePayloads deletes the objects, logging the failures: the rows that referenced them are gone.
func (p *Pruner) deletePayloads(ctx context.Context, keys []string) {
	for _, key := range keys {
		if err := p.payloads.Delete(ctx, key); err != nil {
			p.logError(ctx, "delete payload failed", err)
		}
	}
}
