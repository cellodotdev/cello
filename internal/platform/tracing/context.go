// Package tracing exports spans of runs, stages and task deliveries over OTLP/HTTP. It is the only
// package that imports OpenTelemetry: everything else handles W3C trace context as plain strings.
//
// Runs, stages and deliveries outlive a process, so their span ids are stored or derived and a span is
// recorded when its work ends, with stored start and end times.
package tracing

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Incoming returns the traceparent and tracestate of an incoming request when its traceparent header is
// valid. Both are empty otherwise: the request then starts a new trace, as W3C requires.
func Incoming(h http.Header) (traceparent, tracestate string) {
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(h))
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return "", ""
	}
	return format(sc.TraceID(), sc.SpanID(), sc.TraceFlags()), sc.TraceState().String()
}

// NewTraceparent returns a traceparent with a random trace id and span id, sampled.
func NewTraceparent() string {
	return format(randomTraceID(), randomSpanID(), trace.FlagsSampled)
}

// ChildOf returns a traceparent with the trace id and flags of traceparent and a new random span id; it
// is empty when traceparent is not valid.
func ChildOf(traceparent string) string {
	return WithSpan(traceparent, randomSpanID().String())
}

// WithSpan returns traceparent with its span id replaced by spanID; it is empty when either is not valid.
func WithSpan(traceparent, spanID string) string {
	traceID, _, flags, ok := parse(traceparent)
	if !ok {
		return ""
	}
	id, err := trace.SpanIDFromHex(spanID)
	if err != nil {
		return ""
	}
	return format(traceID, id, flags)
}

// TraceID returns the trace id of traceparent, or "" when it is not valid.
func TraceID(traceparent string) string {
	traceID, _, _, ok := parse(traceparent)
	if !ok {
		return ""
	}
	return traceID.String()
}

// SpanID returns the span id of traceparent, or "" when it is not valid.
func SpanID(traceparent string) string {
	_, spanID, _, ok := parse(traceparent)
	if !ok {
		return ""
	}
	return spanID.String()
}

// DeriveSpanID returns a span id that is a function of parts: 16 hex characters, never all zero.
func DeriveSpanID(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	var id trace.SpanID
	copy(id[:], sum[:8])
	if !id.IsValid() {
		id[7] = 1
	}
	return id.String()
}

func format(traceID trace.TraceID, spanID trace.SpanID, flags trace.TraceFlags) string {
	return "00-" + traceID.String() + "-" + spanID.String() + "-" + hex.EncodeToString([]byte{byte(flags)})
}

// parse splits a version 00 traceparent.
func parse(traceparent string) (traceID trace.TraceID, spanID trace.SpanID, flags trace.TraceFlags, ok bool) {
	parts := strings.Split(traceparent, "-")
	if len(parts) != 4 || parts[0] != "00" || len(parts[3]) != 2 {
		return trace.TraceID{}, trace.SpanID{}, 0, false
	}
	traceID, err := trace.TraceIDFromHex(parts[1])
	if err != nil || len(parts[1]) != 32 {
		return trace.TraceID{}, trace.SpanID{}, 0, false
	}
	spanID, err = trace.SpanIDFromHex(parts[2])
	if err != nil || len(parts[2]) != 16 {
		return trace.TraceID{}, trace.SpanID{}, 0, false
	}
	f, err := hex.DecodeString(parts[3])
	if err != nil {
		return trace.TraceID{}, trace.SpanID{}, 0, false
	}
	return traceID, spanID, trace.TraceFlags(f[0]), true
}

func randomTraceID() trace.TraceID {
	var id trace.TraceID
	for !id.IsValid() {
		_, _ = rand.Read(id[:]) // crypto/rand.Read does not fail on supported platforms
	}
	return id
}

func randomSpanID() trace.SpanID {
	var id trace.SpanID
	for !id.IsValid() {
		_, _ = rand.Read(id[:])
	}
	return id
}
