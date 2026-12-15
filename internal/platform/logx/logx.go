// Package logx carries log correlation fields in a context.Context, so that every line logged with that
// context has them without repeating them in each call.
package logx

import (
	"context"
	"log/slog"
)

// Keys of the correlation fields; every service log line about a request, run, task or worker carries
// the ones it knows (ADR-0008, docs/observability.md).
const (
	KeyRequestID = "request_id"
	KeyRunID     = "run_id"
	KeyNamespace = "namespace"
	KeyPipeline  = "pipeline"
	KeyStage     = "stage"
	KeyTaskID    = "task_id"
	KeyTaskName  = "task_name"
	KeyWorkerID  = "worker_id"
	KeyAttempt   = "attempt"
)

type ctxKey struct{}

// With returns a context whose logged lines carry the slog key-value pairs args in addition to the ones
// ctx already carries. A key that is already set gets the new value. ctx is not modified.
//
// Put a field into the context where it becomes known and do not repeat it as an argument of a log call
// made with that context.
func With(ctx context.Context, args ...any) context.Context {
	prev, _ := ctx.Value(ctxKey{}).([]any)
	merged := append(make([]any, 0, len(prev)+len(args)), prev...)
	for i := 0; i+1 < len(args); i += 2 {
		if j := indexOf(merged, args[i]); j >= 0 {
			merged[j+1] = args[i+1]
			continue
		}
		merged = append(merged, args[i], args[i+1])
	}
	return context.WithValue(ctx, ctxKey{}, merged)
}

// indexOf returns the index of key among the keys (even positions) of pairs, or -1.
func indexOf(pairs []any, key any) int {
	for i := 0; i+1 < len(pairs); i += 2 {
		if pairs[i] == key {
			return i
		}
	}
	return -1
}

// NewHandler wraps h so that every record handled with a context from With carries that context's fields.
func NewHandler(h slog.Handler) slog.Handler {
	return handler{h}
}

type handler struct{ slog.Handler }

func (h handler) Handle(ctx context.Context, r slog.Record) error {
	if fields, _ := ctx.Value(ctxKey{}).([]any); len(fields) > 0 {
		r = r.Clone()
		r.Add(fields...)
	}
	return h.Handler.Handle(ctx, r)
}

func (h handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return handler{h.Handler.WithAttrs(attrs)}
}

func (h handler) WithGroup(name string) slog.Handler {
	return handler{h.Handler.WithGroup(name)}
}
