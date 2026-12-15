//go:build integration

package workers

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/database"
)

// BenchmarkStageProgress10k measures the per-tick cost of judging a stage of 10,000 tasks of which one is still open.
func BenchmarkStageProgress10k(b *testing.B) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		b.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := context.Background()
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 10, MaxIdle: 5})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		b.Fatal(err)
	}
	clean := func() {
		if _, err := db.ExecContext(ctx, `DELETE FROM pipelines WHERE namespace = 'itest-bench'`); err != nil {
			b.Fatal(err)
		}
	}
	clean()
	defer clean()

	var runID string
	err = db.QueryRowContext(ctx, `
		WITH p AS (
			INSERT INTO pipelines (uid, namespace, name, generation, spec)
			VALUES ('22222222-2222-2222-2222-222222222222', 'itest-bench', 'p', 1, '{}') RETURNING id
		)
		INSERT INTO runs (pipeline_id, scheduled_at, stages)
		SELECT id, now(), '[]' FROM p RETURNING id`).Scan(&runID)
	if err != nil {
		b.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `
		INSERT INTO tasks (name, input, run_id, stage_index, batch_index, state)
		SELECT 'itest-bench', '0', $1::uuid, 0, i, CASE WHEN i = 0 THEN 'assigned' ELSE 'succeeded' END
		FROM generate_series(0, 9999) AS i`, runID)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `ANALYZE tasks`); err != nil {
		b.Fatal(err)
	}

	st := NewStore(db, time.Now, 3, Observer{}, noEvents{})
	for b.Loop() {
		p, err := st.StageProgress(ctx, runID, 0)
		if err != nil {
			b.Fatal(err)
		}
		if p.Total != 10000 || p.Succeeded != 9999 {
			b.Fatalf("StageProgress = %+v", p)
		}
	}
}
