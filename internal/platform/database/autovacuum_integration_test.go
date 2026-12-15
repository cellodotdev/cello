//go:build integration

package database

import (
	"io"
	"os"
	"testing"
)

// TestAutovacuumSettingsOfTasksAndWorkers checks that the migrations leave the busy tables with the autovacuum settings
// the performance review chose (docs/performance.md).
func TestAutovacuumSettingsOfTasksAndWorkers(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	db, err := Open(t.Context(), url, Pool{MaxOpen: 2, MaxIdle: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := Migrate(t.Context(), db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}

	want := map[string][]string{
		"tasks": {
			"autovacuum_vacuum_scale_factor=0.01", "autovacuum_vacuum_threshold=5000",
			"autovacuum_vacuum_insert_scale_factor=0.01", "autovacuum_vacuum_insert_threshold=5000",
			"autovacuum_analyze_scale_factor=0.005", "autovacuum_analyze_threshold=5000",
		},
		"workers": {
			"autovacuum_vacuum_scale_factor=0", "autovacuum_vacuum_threshold=500",
			"autovacuum_analyze_scale_factor=0", "autovacuum_analyze_threshold=500",
		},
	}
	for table, options := range want {
		rows, err := db.QueryContext(t.Context(), `SELECT unnest(reloptions) FROM pg_class WHERE relname = $1 AND relkind = 'r'`, table)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]bool{}
		for rows.Next() {
			var o string
			if err := rows.Scan(&o); err != nil {
				t.Fatal(err)
			}
			got[o] = true
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		for _, o := range options {
			if !got[o] {
				t.Errorf("%s: reloptions %v lack %s", table, got, o)
			}
		}
	}
}
