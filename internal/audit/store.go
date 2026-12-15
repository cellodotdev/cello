// Package audit stores and serves the audit records of mutating API calls (ADR-0017).
package audit

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cellodotdev/cello/internal/platform/auditx"
)

// Store keeps audit records in Postgres. It implements auditx.Sink.
type Store struct {
	db *sql.DB
}

// NewStore returns a Store over db.
func NewStore(db *sql.DB) *Store { return &Store{db: db} }

// Append stores r. Empty optional fields are stored as NULL.
func (s *Store) Append(ctx context.Context, r auditx.Record) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO audit_records (at, principal, method, route, status, namespace, pipeline, run_id, worker_id, source_address)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''), NULLIF($8, '')::uuid, NULLIF($9, '')::uuid, $10)`,
		r.At, r.Principal, r.Method, r.Route, r.Status, r.Namespace, r.Pipeline, r.RunID, r.WorkerID, r.SourceAddress)
	if err != nil {
		return fmt.Errorf("audit: append: %w", err)
	}
	return nil
}

// Filter selects records in Store.List.
type Filter struct {
	Namespace     string // only records of this namespace; ignored with AllNamespaces
	AllNamespaces bool   // no namespace filter: records without a namespace are included
	Before        int64  // only records with a smaller id; 0 for the newest
	Limit         int
}

// listQuery builds the statement of Store.List from constant fragments and numbered placeholders.
func listQuery(f Filter) (query string, args []any) {
	var where []string
	placeholder := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	if !f.AllNamespaces {
		where = append(where, "namespace = "+placeholder(f.Namespace))
	}
	if f.Before > 0 {
		where = append(where, "id < "+placeholder(f.Before))
	}
	query = `SELECT id, at, principal, method, route, status, coalesce(namespace, ''), coalesce(pipeline, ''),
			coalesce(run_id::text, ''), coalesce(worker_id::text, ''), source_address
		FROM audit_records`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY id DESC LIMIT " + placeholder(f.Limit+1)
	return query, args
}

// List returns the records matching f, newest first. more reports that older matches exist.
func (s *Store) List(ctx context.Context, f Filter) (records []auditx.Record, more bool, err error) {
	query, args := listQuery(f)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("audit: list: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var r auditx.Record
		if err := rows.Scan(&r.ID, &r.At, &r.Principal, &r.Method, &r.Route, &r.Status, &r.Namespace, &r.Pipeline, &r.RunID, &r.WorkerID, &r.SourceAddress); err != nil {
			return nil, false, fmt.Errorf("audit: list: scan: %w", err)
		}
		records = append(records, r)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("audit: list: %w", err)
	}
	if len(records) > f.Limit {
		records, more = records[:f.Limit], true
	}
	return records, more, nil
}

// Prune deletes up to limit records written before cutoff, oldest first, and returns how many it deleted.
func (s *Store) Prune(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM audit_records WHERE id IN (SELECT id FROM audit_records WHERE at < $1 ORDER BY id LIMIT $2)`, cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("audit: prune: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("audit: prune: %w", err)
	}
	return n, nil
}
