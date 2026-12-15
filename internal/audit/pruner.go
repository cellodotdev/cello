package audit

import (
	"context"
	"log/slog"
	"time"
)

// RecordPruner deletes old records. *Store implements it.
type RecordPruner interface {
	Prune(ctx context.Context, cutoff time.Time, limit int) (int64, error)
}

// Pruner deletes the records older than the retention age, which is RUN_RETENTION: an audit record
// outlives neither the runs it names nor their payloads. A zero retention keeps every record. Like
// workers.Reaper it does not implement NeedLeaderElection, so the manager runs it on the leader only.
type Pruner struct {
	records   RecordPruner
	retention time.Duration
	interval  time.Duration
	batch     int
	now       func() time.Time
	log       *slog.Logger
}

// NewPruner returns a Pruner that prunes every interval, at most batch records per statement.
func NewPruner(records RecordPruner, retention, interval time.Duration, batch int, now func() time.Time, log *slog.Logger) *Pruner {
	return &Pruner{records: records, retention: retention, interval: interval, batch: batch, now: now, log: log}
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

// prune deletes batches until one comes back short. It logs errors and never returns them: the next
// interval repeats whatever failed.
func (p *Pruner) prune(ctx context.Context) {
	if p.retention <= 0 {
		return
	}
	cutoff := p.now().Add(-p.retention)
	var total int64
	for {
		n, err := p.records.Prune(ctx, cutoff, p.batch)
		total += n
		if err != nil {
			if ctx.Err() == nil {
				p.log.ErrorContext(ctx, "prune audit records failed", "error", err)
			}
			break
		}
		if n < int64(p.batch) {
			break
		}
	}
	if total > 0 {
		p.log.InfoContext(ctx, "pruned audit records", "count", total)
	}
}
