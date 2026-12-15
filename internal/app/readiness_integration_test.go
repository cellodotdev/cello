//go:build integration

package app

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/pressly/goose/v3"

	"github.com/cellodotdev/cello/internal/health"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/migrations"
)

func TestReadyzFollowsTheSchemaVersion(t *testing.T) {
	raw := os.Getenv("DATABASE_URL")
	if raw == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := t.Context()
	admin, err := database.Open(ctx, raw, database.Pool{MaxOpen: 2, MaxIdle: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	const schemaName = "itest_readyz"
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

	// A second pool whose connections resolve every table in the scratch schema: the migrations name no schema.
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schemaName)
	u.RawQuery = q.Encode()
	pool, err := database.Open(ctx, u.String(), database.Pool{MaxOpen: 2, MaxIdle: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	// On Postgres 17 the migrations' uuidv7() default needs the fallback, which lands in the scratch schema.
	if err := database.EnsureUUIDv7(ctx, pool); err != nil {
		t.Fatal(err)
	}

	// Everything but the newest migration.
	provider, err := goose.NewProvider(goose.DialectPostgres, pool, migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	sources := provider.ListSources()
	if len(sources) < 2 {
		t.Fatalf("%d migrations, want at least 2", len(sources))
	}
	if _, err := provider.UpTo(ctx, sources[len(sources)-2].Version); err != nil {
		t.Fatal(err)
	}

	schema, err := database.NewSchema(pool)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	health.Routes(mux, []health.Check{health.Database(pool), health.Schema(schema)}, slog.New(slog.DiscardHandler))
	readyz := func() (int, string) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", nil))
		return rec.Code, rec.Body.String()
	}

	if code, body := readyz(); code != http.StatusServiceUnavailable || !strings.Contains(body, `{"name":"schema","status":"unavailable"}`) || !strings.Contains(body, `{"name":"database","status":"ok"}`) {
		t.Fatalf("/readyz with a pending migration = %d %s, want 503 with the schema check unavailable", code, body)
	}
	if err := database.Migrate(ctx, pool, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	if code, body := readyz(); code != http.StatusOK {
		t.Fatalf("/readyz after migrating = %d %s, want 200", code, body)
	}
}
