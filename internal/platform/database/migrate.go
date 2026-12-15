package database

import (
	"context"
	"database/sql"
	"fmt"
	"io"

	"github.com/pressly/goose/v3"

	"github.com/cellodotdev/cello/migrations"
)

// Migrate runs a goose command ("up", "down" one step, or "status") against db
// using the migrations embedded in the binary, reporting to out.
func Migrate(ctx context.Context, db *sql.DB, command string, out io.Writer) error {
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS)
	if err != nil {
		return fmt.Errorf("database: migrate: new provider: %w", err)
	}

	switch command {
	case "up":
		if err := EnsureUUIDv7(ctx, db); err != nil {
			return err
		}
		results, err := provider.Up(ctx)
		if err != nil {
			return fmt.Errorf("database: migrate up: %w", err)
		}
		for _, r := range results {
			fmt.Fprintf(out, "applied %d %s\n", r.Source.Version, r.Source.Path)
		}
	case "down":
		r, err := provider.Down(ctx)
		if err != nil {
			return fmt.Errorf("database: migrate down: %w", err)
		}
		fmt.Fprintf(out, "rolled back %d %s\n", r.Source.Version, r.Source.Path)
	case "status":
		statuses, err := provider.Status(ctx)
		if err != nil {
			return fmt.Errorf("database: migrate status: %w", err)
		}
		for _, s := range statuses {
			fmt.Fprintf(out, "%-16d %-8s %s\n", s.Source.Version, s.State, s.Source.Path)
		}
	default:
		return fmt.Errorf("migrate: unknown command %q (want up|down|status)", command)
	}
	return nil
}
