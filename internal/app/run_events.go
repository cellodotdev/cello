package app

import (
	"context"
	"database/sql"
	"time"

	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/workers"
)

// runEvents adapts the run history of internal/pipelines to the task queue, so that internal/workers
// writes task events in its own transactions without importing internal/pipelines.
type runEvents struct {
	store *pipelines.Store
}

var _ workers.RunEvents = runEvents{}

func (r runEvents) Append(ctx context.Context, tx *sql.Tx, at time.Time, events []workers.RunEvent) error {
	converted := make([]pipelines.Event, len(events))
	for i, e := range events {
		converted[i] = pipelines.Event(e)
	}
	return r.store.AppendEvents(ctx, tx, at, converted)
}
