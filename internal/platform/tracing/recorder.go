package tracing

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdkresource "go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Span is a finished piece of work to export. Traceparent is the span's own context; an empty
// ParentSpanID makes it a root span; a non-empty Error marks it failed.
type Span struct {
	Name         string
	Traceparent  string
	Tracestate   string
	ParentSpanID string
	Start, End   time.Time
	Attributes   map[string]any // string, bool, int, int64 or float64 values
	Error        string
}

// Config configures New. An empty Endpoint turns export off.
type Config struct {
	Endpoint       string // base URL of an OTLP/HTTP receiver; the exporter appends /v1/traces
	ServiceName    string
	ServiceVersion string
}

// Recorder exports Spans. A nil or disabled Recorder records nothing.
type Recorder struct {
	provider *sdktrace.TracerProvider // nil: disabled
	tracer   trace.Tracer
}

// New returns a Recorder that exports to c.Endpoint over OTLP/HTTP. Without an endpoint it has no
// exporter and starts no goroutine. SDK errors are logged to log as warnings.
func New(ctx context.Context, c Config, log *slog.Logger) (*Recorder, error) {
	if c.Endpoint == "" {
		return &Recorder{}, nil
	}
	endpoint, err := url.JoinPath(c.Endpoint, "v1/traces")
	if err != nil {
		return nil, fmt.Errorf("tracing: endpoint: %w", err)
	}
	exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint))
	if err != nil {
		return nil, fmt.Errorf("tracing: exporter: %w", err)
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		log.Warn("opentelemetry error", "error", err)
	}))
	return newRecorder(c, sdktrace.WithBatcher(exp)), nil
}

// newRecorder builds a Recorder around the exporter option, which is WithBatcher in production and
// WithSyncer in tests.
func newRecorder(c Config, exporter sdktrace.TracerProviderOption) *Recorder {
	provider := sdktrace.NewTracerProvider(
		exporter,
		sdktrace.WithResource(sdkresource.NewSchemaless(
			attribute.String("service.name", c.ServiceName),
			attribute.String("service.version", c.ServiceVersion),
		)),
		sdktrace.WithIDGenerator(forcedIDs{}),
	)
	return &Recorder{provider: provider, tracer: provider.Tracer("github.com/cellodotdev/cello")}
}

// Enabled reports whether Record exports.
func (r *Recorder) Enabled() bool { return r != nil && r.provider != nil }

// Shutdown flushes the spans that are still buffered and stops the exporter.
func (r *Recorder) Shutdown(ctx context.Context) error {
	if !r.Enabled() {
		return nil
	}
	return r.provider.Shutdown(ctx)
}

// Record exports s with the ids, start and end it carries. It does nothing when the Recorder is nil or
// disabled or when s.Traceparent is not valid.
func (r *Recorder) Record(ctx context.Context, s Span) {
	if !r.Enabled() {
		return
	}
	traceID, spanID, flags, ok := parse(s.Traceparent)
	if !ok {
		return
	}
	if s.ParentSpanID != "" {
		parentID, err := trace.SpanIDFromHex(s.ParentSpanID)
		if err != nil {
			return
		}
		state, _ := trace.ParseTraceState(s.Tracestate) // an unparsable tracestate is dropped, not fatal
		ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: traceID, SpanID: parentID, TraceFlags: flags, TraceState: state, Remote: true,
		}))
	}
	ctx = context.WithValue(ctx, wantedKey{}, wanted{traceID: traceID, spanID: spanID})

	_, span := r.tracer.Start(ctx, s.Name, trace.WithTimestamp(s.Start), trace.WithAttributes(attributes(s.Attributes)...))
	if s.Error != "" {
		span.SetStatus(codes.Error, s.Error)
	}
	span.End(trace.WithTimestamp(s.End))
}

func attributes(m map[string]any) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, len(m))
	for k, v := range m {
		switch v := v.(type) {
		case string:
			out = append(out, attribute.String(k, v))
		case bool:
			out = append(out, attribute.Bool(k, v))
		case int:
			out = append(out, attribute.Int(k, v))
		case int64:
			out = append(out, attribute.Int64(k, v))
		case float64:
			out = append(out, attribute.Float64(k, v))
		default:
			out = append(out, attribute.String(k, fmt.Sprint(v)))
		}
	}
	slices.SortFunc(out, func(a, b attribute.KeyValue) int { return strings.Compare(string(a.Key), string(b.Key)) })
	return out
}

type wantedKey struct{}

// wanted are the ids the next span started with its context must get.
type wanted struct {
	traceID trace.TraceID
	spanID  trace.SpanID
}

// forcedIDs is the SDK's id generator: it hands out the ids Record put into the context, because a
// span's ids are decided before it ends and stored, not drawn when it starts.
type forcedIDs struct{}

func (forcedIDs) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	if w, ok := ctx.Value(wantedKey{}).(wanted); ok {
		return w.traceID, w.spanID
	}
	return randomTraceID(), randomSpanID()
}

func (forcedIDs) NewSpanID(ctx context.Context, _ trace.TraceID) trace.SpanID {
	if w, ok := ctx.Value(wantedKey{}).(wanted); ok {
		return w.spanID
	}
	return randomSpanID()
}
