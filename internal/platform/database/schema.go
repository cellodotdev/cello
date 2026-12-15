package database

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/pressly/goose/v3"

	"github.com/cellodotdev/cello/migrations"
)

// Schema reports how the database's schema version compares with the migrations embedded in the binary.
type Schema struct {
	provider *goose.Provider
}

// NewSchema returns a Schema for db.
func NewSchema(db *sql.DB) (*Schema, error) {
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS)
	if err != nil {
		return nil, fmt.Errorf("database: schema: new provider: %w", err)
	}
	return &Schema{provider: provider}, nil
}

// Versions returns the newest migration applied to the database and the newest one this binary embeds.
func (s *Schema) Versions(ctx context.Context) (current, target int64, err error) {
	current, target, err = s.provider.GetVersions(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("database: schema versions: %w", err)
	}
	return current, target, nil
}
