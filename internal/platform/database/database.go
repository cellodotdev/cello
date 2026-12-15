// Package database opens and migrates the Postgres database.
package database

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// connectTimeout bounds one attempt to connect, handshake included, unless the URL sets connect_timeout. Without a bound
// an attempt that the network swallows (the SYN to a Service whose pod just went away is dropped, and the kernel
// retries it for about two minutes) keeps the listener, a pool connection or an engine pass waiting long after the
// database is back.
const connectTimeout = 5 * time.Second

// connConfig parses the connection URL and applies the default connect timeout.
func connConfig(url string) (*pgx.ConnConfig, error) {
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = connectTimeout
	}
	return cfg, nil
}

// Pool sizes the connection pool; StatementTimeout 0 leaves the server's default (no limit).
type Pool struct {
	MaxOpen, MaxIdle int
	// StatementTimeout is set on every connection of the pool as the Postgres statement_timeout: a statement that runs
	// longer is cancelled (SQLSTATE 57014), so that one bad query cannot hold a connection for ever.
	StatementTimeout time.Duration
}

// pingTimeout bounds one ping.
const pingTimeout = 5 * time.Second

// Pinger is what AwaitReachable needs of a pool.
type Pinger interface {
	PingContext(ctx context.Context) error
}

func ping(ctx context.Context, db Pinger) error {
	ctx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("database: ping: %w", err)
	}
	return nil
}

// NewPool returns the pool for url without connecting: connections open on first use.
func NewPool(url string, pool Pool) (*sql.DB, error) {
	cfg, err := connConfig(url)
	if err != nil {
		return nil, fmt.Errorf("database: open: %w", err)
	}
	if pool.StatementTimeout > 0 {
		cfg.RuntimeParams["statement_timeout"] = strconv.FormatInt(pool.StatementTimeout.Milliseconds(), 10)
	}
	db := stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(pool.MaxOpen)
	db.SetMaxIdleConns(pool.MaxIdle)
	db.SetConnMaxIdleTime(5 * time.Minute)
	return db, nil
}

// Open connects to Postgres and verifies the connection with one ping.
func Open(ctx context.Context, url string, pool Pool) (*sql.DB, error) {
	db, err := NewPool(url, pool)
	if err != nil {
		return nil, err
	}
	if err := ping(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}
