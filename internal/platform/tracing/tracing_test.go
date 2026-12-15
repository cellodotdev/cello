package tracing

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const (
	callerTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	callerTraceID     = "4bf92f3577b34da6a3ce929d0e0e4736"
)

func TestIncoming(t *testing.T) {
	tests := []struct {
		name        string
		traceparent string
		tracestate  string
		want        string
		wantState   string
	}{
		{"valid", callerTraceparent, "vendor=x", callerTraceparent, "vendor=x"},
		{"valid without state", callerTraceparent, "", callerTraceparent, ""},
		{"absent", "", "", "", ""},
		{"malformed", "00-nothex-00f067aa0ba902b7-01", "vendor=x", "", ""},
		{"all-zero trace id", "00-00000000000000000000000000000000-00f067aa0ba902b7-01", "", "", ""},
		{"too short", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7", "", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := http.Header{}
			if tt.traceparent != "" {
				h.Set("Traceparent", tt.traceparent)
			}
			if tt.tracestate != "" {
				h.Set("Tracestate", tt.tracestate)
			}
			got, state := Incoming(h)
			if got != tt.want || state != tt.wantState {
				t.Errorf("Incoming = %q, %q; want %q, %q", got, state, tt.want, tt.wantState)
			}
		})
	}
}

func TestChildOfKeepsTheTraceAndChangesTheSpan(t *testing.T) {
	child := ChildOf(callerTraceparent)
	if TraceID(child) != callerTraceID || SpanID(child) == "00f067aa0ba902b7" || SpanID(child) == "" {
		t.Errorf("ChildOf = %q, want trace %s and a new span id", child, callerTraceID)
	}
	if !strings.HasSuffix(child, "-01") {
		t.Errorf("ChildOf = %q, want the flags kept", child)
	}
	if ChildOf("garbage") != "" {
		t.Error("ChildOf of a malformed traceparent is not empty")
	}
	if got := WithSpan(callerTraceparent, "1111111111111111"); got != "00-"+callerTraceID+"-1111111111111111-01" {
		t.Errorf("WithSpan = %q", got)
	}
	if got := NewTraceparent(); TraceID(got) == "" || SpanID(got) == "" || !strings.HasSuffix(got, "-01") {
		t.Errorf("NewTraceparent = %q, want a valid sampled traceparent", got)
	}
}

func TestDeriveSpanID(t *testing.T) {
	a, b := DeriveSpanID("run", "0"), DeriveSpanID("run", "0")
	if a != b || len(a) != 16 {
		t.Errorf("DeriveSpanID is not stable: %q, %q", a, b)
	}
	if DeriveSpanID("run", "0") == DeriveSpanID("run", "1") || DeriveSpanID("ab", "c") == DeriveSpanID("a", "bc") {
		t.Error("DeriveSpanID collides for different parts")
	}
	if a == "0000000000000000" {
		t.Error("DeriveSpanID returned an invalid all-zero id")
	}
}

func TestNewWithoutEndpointIsDisabled(t *testing.T) {
	rec, err := New(t.Context(), Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Enabled() {
		t.Error("a Recorder without an endpoint is enabled")
	}
	rec.Record(t.Context(), Span{Name: "x", Traceparent: callerTraceparent}) // must not panic
	if err := rec.Shutdown(t.Context()); err != nil {
		t.Errorf("Shutdown = %v", err)
	}
	var none *Recorder
	none.Record(t.Context(), Span{})
	if none.Enabled() {
		t.Error("a nil Recorder is enabled")
	}
}

func TestRecordKeepsStoredIdsAndTimes(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	rec := newRecorder(Config{ServiceName: "test"}, sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = rec.Shutdown(t.Context()) })

	start := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	end := start.Add(90 * time.Second)
	own := WithSpan(callerTraceparent, "aaaaaaaaaaaaaaaa")
	rec.Record(t.Context(), Span{
		Name: "stage fetch", Traceparent: own, ParentSpanID: "bbbbbbbbbbbbbbbb", Start: start, End: end,
		Attributes: map[string]any{"cello.stage.index": 2, "cello.pipeline": "p", "cello.ok": true},
		Error:      "boom",
	})
	rec.Record(t.Context(), Span{Name: "run p", Traceparent: WithSpan(callerTraceparent, "bbbbbbbbbbbbbbbb"), Start: start, End: end})

	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("exported %d spans, want 2", len(spans))
	}
	child, root := spans[0], spans[1]
	if child.SpanContext.TraceID().String() != callerTraceID || child.SpanContext.SpanID().String() != "aaaaaaaaaaaaaaaa" ||
		child.Parent.SpanID().String() != "bbbbbbbbbbbbbbbb" {
		t.Errorf("child ids = trace %s span %s parent %s", child.SpanContext.TraceID(), child.SpanContext.SpanID(), child.Parent.SpanID())
	}
	if !child.StartTime.Equal(start) || !child.EndTime.Equal(end) {
		t.Errorf("child times = %v to %v, want %v to %v", child.StartTime, child.EndTime, start, end)
	}
	if child.Status.Code != codes.Error || child.Status.Description != "boom" {
		t.Errorf("child status = %+v, want error boom", child.Status)
	}
	var keys []string
	for _, kv := range child.Attributes {
		keys = append(keys, string(kv.Key))
	}
	if !slices.Equal(keys, []string{"cello.ok", "cello.pipeline", "cello.stage.index"}) {
		t.Errorf("child attributes = %v", keys)
	}
	if root.SpanContext.SpanID().String() != "bbbbbbbbbbbbbbbb" || root.SpanContext.TraceID().String() != callerTraceID || root.Parent.IsValid() {
		t.Errorf("root = span %s trace %s parent valid %v; want bbbb… in the caller's trace with no parent", root.SpanContext.SpanID(), root.SpanContext.TraceID(), root.Parent.IsValid())
	}
}
