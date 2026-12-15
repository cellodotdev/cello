//go:build integration

package audit

import (
	"context"
	"database/sql"
	"io"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pressly/goose/v3"

	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/migrations"
)

const (
	itestPrincipal = "system:serviceaccount:itest-audit:api"
	runUUID        = "11111111-1111-1111-1111-111111111111"
	workerUUID     = "22222222-2222-2222-2222-222222222222"
)

func openDatabase(t *testing.T, rawURL string) *sql.DB {
	t.Helper()
	db, err := database.Open(t.Context(), rawURL, database.Pool{MaxOpen: 4, MaxIdle: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func databaseURL(t *testing.T) string {
	t.Helper()
	raw := os.Getenv("DATABASE_URL")
	if raw == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	return raw
}

func TestStore(t *testing.T) {
	ctx := t.Context()
	db := openDatabase(t, databaseURL(t))
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		if _, err := db.ExecContext(context.Background(), `DELETE FROM audit_records WHERE principal = $1`, itestPrincipal); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	t.Cleanup(clean)
	st := NewStore(db)

	at := time.Date(2001, 1, 1, 12, 0, 0, 0, time.UTC)
	record := func(namespace string, offset time.Duration) auditx.Record {
		return auditx.Record{At: at.Add(offset), Principal: itestPrincipal, Method: "POST", Route: "/v1/runs/{runId}/cancel", Status: 200, Namespace: namespace, SourceAddress: "10.0.0.1"}
	}
	full := record("itest-audit-a", 0)
	full.Pipeline, full.RunID, full.WorkerID = "p", runUUID, workerUUID
	for _, r := range []auditx.Record{
		full,
		record("itest-audit-a", time.Second),
		record("itest-audit-b", 2*time.Second),
		record("", 3*time.Second),
	} {
		if err := st.Append(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	ours := func(rs []auditx.Record) []auditx.Record {
		return slices.DeleteFunc(slices.Clone(rs), func(r auditx.Record) bool { return r.Principal != itestPrincipal })
	}

	t.Run("a namespace lists its records newest first, optional fields intact", func(t *testing.T) {
		got, more, err := st.List(ctx, Filter{Namespace: "itest-audit-a", Limit: 10})
		if err != nil || more || len(got) != 2 {
			t.Fatalf("List = %+v, more %v, %v; want the two records of itest-audit-a", got, more, err)
		}
		if !got[0].At.Equal(at.Add(time.Second)) || got[0].Pipeline != "" || got[0].RunID != "" || got[0].WorkerID != "" {
			t.Errorf("newest = %+v, want the one without optional fields", got[0])
		}
		want := full
		want.ID, want.At = got[1].ID, got[1].At
		if got[1] != want || !got[1].At.Equal(at) || got[0].ID <= got[1].ID {
			t.Errorf("oldest = %+v, want %+v, with a smaller id than the newest", got[1], want)
		}
	})

	t.Run("without a namespace filter the records without a namespace are listed too", func(t *testing.T) {
		got, _, err := st.List(ctx, Filter{AllNamespaces: true, Limit: 200})
		if err != nil {
			t.Fatal(err)
		}
		mine := ours(got)
		if len(mine) != 4 || mine[0].Namespace != "" {
			t.Fatalf("records = %+v, want our four, the one without a namespace first", mine)
		}
		other, _, err := st.List(ctx, Filter{Namespace: "itest-audit-b", Limit: 10})
		if err != nil || len(other) != 1 || other[0].Namespace != "itest-audit-b" {
			t.Fatalf("List(itest-audit-b) = %+v, %v", other, err)
		}
	})

	t.Run("a cursor continues after the last record of the page", func(t *testing.T) {
		first, more, err := st.List(ctx, Filter{Namespace: "itest-audit-a", Limit: 1})
		if err != nil || !more || len(first) != 1 {
			t.Fatalf("first page = %+v, more %v, %v; want one record and more", first, more, err)
		}
		second, more, err := st.List(ctx, Filter{Namespace: "itest-audit-a", Limit: 1, Before: first[0].ID})
		if err != nil || more || len(second) != 1 || second[0].ID >= first[0].ID {
			t.Fatalf("second page = %+v, more %v, %v; want the older record and no more", second, more, err)
		}
	})

	t.Run("an UPDATE is refused", func(t *testing.T) {
		_, err := db.ExecContext(ctx, `UPDATE audit_records SET status = 500 WHERE principal = $1`, itestPrincipal)
		if err == nil || !strings.Contains(err.Error(), "audit_records is append-only") {
			t.Fatalf("UPDATE error = %v, want the append-only error", err)
		}
	})

	t.Run("prune deletes records before the cutoff in batches", func(t *testing.T) {
		// All four records were written with times in 2001; no other record is that old.
		cutoff := at.Add(2*time.Second + time.Millisecond)
		n, err := st.Prune(ctx, cutoff, 2)
		if err != nil || n != 2 {
			t.Fatalf("Prune(limit 2) = %d, %v; want 2", n, err)
		}
		n, err = st.Prune(ctx, cutoff, 2)
		if err != nil || n != 1 {
			t.Fatalf("second Prune = %d, %v; want the last of the three older records", n, err)
		}
		left, _, err := st.List(ctx, Filter{AllNamespaces: true, Limit: 200})
		if mine := ours(left); err != nil || len(mine) != 1 || mine[0].Namespace != "" {
			t.Fatalf("records left = %+v, %v; want the newest, which is after the cutoff", mine, err)
		}
	})
}

func TestMigrationRollsBackAndForward(t *testing.T) {
	raw := databaseURL(t)
	ctx := t.Context()
	admin := openDatabase(t, raw)
	const schemaName = "itest_audit_migration"
	if _, err := admin.ExecContext(ctx, `DROP SCHEMA IF EXISTS `+schemaName+` CASCADE`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, `CREATE SCHEMA `+schemaName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS `+schemaName+` CASCADE`); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schemaName)
	u.RawQuery = q.Encode()
	pool := openDatabase(t, u.String())
	if err := database.EnsureUUIDv7(ctx, pool); err != nil {
		t.Fatal(err)
	}

	provider, err := goose.NewProvider(goose.DialectPostgres, pool, migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	exists := func() (table, function bool) {
		t.Helper()
		var tbl, fn sql.NullString
		err := pool.QueryRowContext(ctx, `SELECT to_regclass('audit_records')::text, to_regproc('audit_records_append_only')::text`).Scan(&tbl, &fn)
		if err != nil {
			t.Fatal(err)
		}
		return tbl.Valid, fn.Valid
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if table, function := exists(); !table || !function {
		t.Fatalf("after Up: table %v, function %v; want both", table, function)
	}
	sources := provider.ListSources()
	index := slices.IndexFunc(sources, func(s *goose.Source) bool { return strings.Contains(s.Path, "create_audit_records") })
	if index < 1 {
		t.Fatalf("no migration create_audit_records in %d sources", len(sources))
	}
	if _, err := provider.DownTo(ctx, sources[index-1].Version); err != nil {
		t.Fatal(err)
	}
	if table, function := exists(); table || function {
		t.Fatalf("after DownTo: table %v, function %v; want neither", table, function)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if table, function := exists(); !table || !function {
		t.Fatalf("after Up again: table %v, function %v; want both", table, function)
	}
}
