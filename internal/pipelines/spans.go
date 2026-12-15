package pipelines

import (
	"context"
	"strconv"
	"time"

	"github.com/cellodotdev/cello/internal/platform/tracing"
)

// SpanRecorder exports finished spans. *tracing.Recorder implements it.
type SpanRecorder interface {
	Record(ctx context.Context, s tracing.Span)
}

// stageSpanID is the span id of a stage: derived, so that the stage's tasks can name it as their parent
// before the stage span is exported.
func stageSpanID(runTraceparent string, stage int) string {
	return tracing.DeriveSpanID(tracing.SpanID(runTraceparent), strconv.Itoa(stage))
}

// stageTraceparent is the trace context of a stage span; empty when the run has no trace context.
func stageTraceparent(runTraceparent string, stage int) string {
	return tracing.WithSpan(runTraceparent, stageSpanID(runTraceparent, stage))
}

// recordStageSpan exports the span of stage of run, which ended at end. failure is the reason the stage
// failed the run, empty otherwise. A stage without tasks has no span.
func recordStageSpan(ctx context.Context, rec SpanRecorder, run Run, stage int, p StageProgress, failure string, end time.Time) {
	if rec == nil || run.Traceparent == "" || p.Total == 0 || stage >= len(run.Stages) {
		return
	}
	name := run.Stages[stage].Name
	rec.Record(ctx, tracing.Span{
		Name:         "stage " + name,
		Traceparent:  stageTraceparent(run.Traceparent, stage),
		Tracestate:   run.Tracestate,
		ParentSpanID: tracing.SpanID(run.Traceparent),
		Start:        p.QueuedAt,
		End:          end,
		Attributes: map[string]any{
			"cello.namespace":          run.Namespace,
			"cello.pipeline":           run.Name,
			"cello.run.id":             run.ID,
			"cello.stage.name":         name,
			"cello.stage.index":        stage,
			"cello.stage.tasks":        p.Total,
			"cello.stage.failed_tasks": p.Failed,
		},
		Error: failure,
	})
}

// recordRunSpan exports the span of run, which ended in state at end; message is the failure of a failed run.
func recordRunSpan(ctx context.Context, rec SpanRecorder, run Run, state, message string, end time.Time) {
	if rec == nil || run.Traceparent == "" {
		return
	}
	s := tracing.Span{
		Name:         "run " + run.Name,
		Traceparent:  run.Traceparent,
		Tracestate:   run.Tracestate,
		ParentSpanID: run.TraceParentSpanID,
		Start:        run.StartedAt,
		End:          end,
		Attributes: map[string]any{
			"cello.namespace":   run.Namespace,
			"cello.pipeline":    run.Name,
			"cello.run.id":      run.ID,
			"cello.run.trigger": run.Trigger(),
			"cello.run.state":   state,
		},
	}
	if state == RunFailed {
		s.Error = message
		if s.Error == "" {
			s.Error = state
		}
	}
	rec.Record(ctx, s)
}
