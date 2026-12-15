//go:build integration

package database

import (
	"os"
	"testing"
	"time"
)

func TestOpenAppliesTheStatementTimeout(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	tests := []struct {
		name    string
		timeout time.Duration
		want    string
	}{
		{"set", 30 * time.Second, "30s"},
		{"server default", 0, "0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, err := Open(t.Context(), url, Pool{MaxOpen: 2, MaxIdle: 1, StatementTimeout: tt.timeout})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			var got string
			if err := db.QueryRowContext(t.Context(), `SHOW statement_timeout`).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("statement_timeout = %q, want %q", got, tt.want)
			}
		})
	}
}
