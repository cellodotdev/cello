package database

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// Listener calls a function for every notification on a Postgres channel.
type Listener struct {
	url      string
	channel  string
	log      *slog.Logger
	onNotify func()
	metrics  *Metrics

	connected atomic.Bool // the LISTEN statement succeeded on the current connection
}

// NewListener returns a Listener of channel on the database at url. m may be nil.
func NewListener(url, channel string, log *slog.Logger, onNotify func(), m *Metrics) *Listener {
	return &Listener{url: url, channel: channel, log: log, onNotify: onNotify, metrics: m}
}

// Connected reports whether the Listener currently holds a connection that is listening.
func (l *Listener) Connected() bool { return l.connected.Load() }

// Run calls onNotify for every notification, and once after each (re)connect so notifications
// missed while disconnected are caught up. It reconnects every second after errors (the readiness check needs the
// task listener back within seconds of a database restart) and returns nil when ctx is cancelled.
//
// Only the first failure of an outage is logged at warn level; the attempts that follow are logged at debug level,
// and the reconnect at info level with their number, so that an outage does not write a line per second.
func (l *Listener) Run(ctx context.Context) error {
	failed := 0 // consecutive failed attempts
	for {
		err := l.listenOnce(ctx, func() {
			if failed > 0 {
				l.log.InfoContext(ctx, "listen connection restored", "channel", l.channel, "attempts", failed)
			}
			failed = 0
		})
		if ctx.Err() != nil {
			return nil
		}
		l.metrics.reconnected(l.channel)
		if failed == 0 {
			l.log.WarnContext(ctx, "listen connection lost", "channel", l.channel, "error", err)
		} else {
			l.log.DebugContext(ctx, "listen reconnect failed", "channel", l.channel, "attempt", failed+1, "error", err)
		}
		failed++
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
}

// listenOnce holds one connection until it fails or ctx is cancelled. It calls onListening once the connection listens.
func (l *Listener) listenOnce(ctx context.Context, onListening func()) error {
	cfg, err := connConfig(l.url)
	if err != nil {
		return fmt.Errorf("database: listen: parse url: %w", err)
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("database: listen: connect: %w", err)
	}
	defer func() {
		// ctx may already be cancelled; closing needs its own deadline.
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()

	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{l.channel}.Sanitize()); err != nil {
		return fmt.Errorf("database: listen: %w", err)
	}
	l.connected.Store(true)
	defer l.connected.Store(false)
	onListening()
	l.onNotify()
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return fmt.Errorf("database: listen: wait: %w", err)
		}
		l.onNotify()
	}
}
