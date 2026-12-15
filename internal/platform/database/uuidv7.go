package database

import (
	"context"
	"database/sql"
	"fmt"
)

// uuidv7Definition follows Postgres 18's uuidv7(): a v4 UUID whose first 48
// bits are the Unix time in milliseconds, followed by the version nibble 7 and
// 12 bits of the sub-millisecond fraction. The fraction keeps ids generated in
// the same millisecond in creation order, which queries that break ties by id
// rely on. The variant and the remaining random bits come from gen_random_uuid.
const uuidv7Definition = `CREATE FUNCTION uuidv7() RETURNS uuid LANGUAGE sql VOLATILE PARALLEL SAFE AS $fn$
  SELECT encode(overlay(overlay(uuid_send(gen_random_uuid())
    PLACING substring(int8send(t.us / 1000) FROM 3) FROM 1 FOR 6)
    PLACING int2send((28672 + (t.us % 1000) * 4096 / 1000)::smallint) FROM 7 FOR 2), 'hex')::uuid
  FROM (SELECT floor(extract(epoch FROM clock_timestamp()) * 1000000)::bigint AS us) t
$fn$`

// EnsureUUIDv7 defines uuidv7() when the server has none. The migrations use it
// as the default of every primary key, and Postgres only ships it from version
// 18; on 17 the function is created in the first schema of the search_path,
// next to the tables. On 18 pg_catalog.uuidv7 resolves and nothing happens.
// It is idempotent. See docs/adr/0015-supported-postgres-versions.md.
func EnsureUUIDv7(ctx context.Context, db *sql.DB) error {
	stmt := `DO $do$ BEGIN IF to_regprocedure('uuidv7()') IS NULL THEN ` + uuidv7Definition + `; END IF; END $do$`
	if _, err := db.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("database: ensure uuidv7: %w", err)
	}
	return nil
}
