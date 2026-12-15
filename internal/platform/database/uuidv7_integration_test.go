//go:build integration

package database

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestUUIDv7Fallback(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := t.Context()
	db, err := Open(ctx, url, Pool{MaxOpen: 5, MaxIdle: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	const schemaName = "itest_uuidv7"
	if _, err := db.ExecContext(ctx, `DROP SCHEMA IF EXISTS `+schemaName+` CASCADE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE SCHEMA `+schemaName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS `+schemaName+` CASCADE`); err != nil {
			t.Error(err)
		}
	})

	// The fallback body is tested on every server, also where the built-in exists.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.ExecContext(ctx, `SET search_path TO `+schemaName); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, uuidv7Definition); err != nil {
		t.Fatal(err)
	}

	generate := func() string {
		t.Helper()
		var id string
		if err := conn.QueryRowContext(ctx, `SELECT `+schemaName+`.uuidv7()::text`).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}

	previous := ""
	for range 50 {
		id := generate()
		if id <= previous {
			t.Fatalf("ids generated one after the other do not sort ascending: %s, %s", previous, id)
		}
		previous = id
		if id[14] != '7' {
			t.Fatalf("%s: version nibble %q, want 7", id, id[14])
		}
		if !strings.ContainsRune("89ab", rune(id[19])) {
			t.Fatalf("%s: variant %q, want one of 89ab", id, id[19])
		}
		ms, err := strconv.ParseInt(id[:8]+id[9:13], 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		if d := time.Since(time.UnixMilli(ms)); d > 5*time.Second || d < -5*time.Second {
			t.Fatalf("%s: timestamp is %s away from now", id, d)
		}
	}

	first := generate()
	time.Sleep(2 * time.Millisecond)
	second := generate()
	if first >= second {
		t.Fatalf("ids generated 2 ms apart do not sort ascending: %s, %s", first, second)
	}

	for range 2 {
		if err := EnsureUUIDv7(ctx, db); err != nil {
			t.Fatal(err)
		}
	}
	var id string
	if err := db.QueryRowContext(ctx, `SELECT uuidv7()::text`).Scan(&id); err != nil {
		t.Fatal(err)
	}
}
