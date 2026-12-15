package pipelines

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// workersReady is the type of the condition that says whether the managed workers of a pipeline are ready.
const workersReady = "WorkersReady"

// QueuePause is a stage queue that is paused until Until.
type QueuePause struct {
	Namespace, Pipeline, Name string
	Until                     time.Time
}

// StageStatusReader reads what the stage status reports from the task queue. internal/app adapts the task
// queue to it.
type StageStatusReader interface {
	// ActivePauses returns the stage queues that are paused now.
	ActivePauses(ctx context.Context) ([]QueuePause, error)
	// StageDemand returns the open tasks of every stage queue.
	StageDemand(ctx context.Context) ([]StageDemand, error)
}

// StageStatusSyncer is the only writer of status.stages, status.workers and the WorkersReady condition of every
// Pipeline, so that operators see paused stages, worker readiness and queue depth with kubectl. The pauses and
// tasks live in the orchestrator's database and the Deployments in the cluster; the syncer copies them.
type StageStatusSyncer struct {
	client   client.Client
	queues   StageStatusReader
	interval time.Duration
	log      *slog.Logger
}

// NewStageStatusSyncer returns a StageStatusSyncer that syncs every interval through c.
func NewStageStatusSyncer(c client.Client, queues StageStatusReader, interval time.Duration, log *slog.Logger) *StageStatusSyncer {
	return &StageStatusSyncer{client: c, queues: queues, interval: interval, log: log}
}

// Start syncs every interval until ctx is done. It is a controller-runtime manager Runnable.
func (s *StageStatusSyncer) Start(ctx context.Context) error {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		if err := s.Sync(ctx); err != nil && ctx.Err() == nil {
			s.log.ErrorContext(ctx, "sync stage status failed", "error", err)
		}
	}
}

// NeedLeaderElection reports true: one replica patches the statuses.
func (*StageStatusSyncer) NeedLeaderElection() bool { return true }

// Sync patches the stage status of every Pipeline whose status changed. A Pipeline it cannot patch, a conflict
// with the reconciler's own update included, is logged and does not stop the pass; the next pass repeats it.
func (s *StageStatusSyncer) Sync(ctx context.Context) error {
	pauses, err := s.queues.ActivePauses(ctx)
	if err != nil {
		return fmt.Errorf("pipelines: read pauses: %w", err)
	}
	open, err := s.queues.StageDemand(ctx)
	if err != nil {
		return fmt.Errorf("pipelines: read stage demand: %w", err)
	}
	demand := make(map[string]StageDemand, len(open))
	for _, d := range open {
		demand[stageKey(d.Namespace, d.Pipeline, d.Stage)] = d
	}
	var list v1alpha1.PipelineList
	if err := s.client.List(ctx, &list); err != nil {
		return fmt.Errorf("pipelines: list pipelines: %w", err)
	}
	for i := range list.Items {
		p := &list.Items[i]
		next := p.DeepCopy()
		if err := s.fill(ctx, next, pauses, demand); err != nil {
			s.log.ErrorContext(ctx, "read worker deployments failed", "namespace", p.Namespace, "pipeline", p.Name, "error", err)
			continue
		}
		if equality.Semantic.DeepEqual(p.Status, next.Status) {
			continue
		}
		// The optimistic lock keeps a patch built from a stale list from reverting the reconciler's update.
		patch := client.MergeFromWithOptions(p.DeepCopy(), client.MergeFromWithOptimisticLock{})
		if err := s.client.Status().Patch(ctx, next, patch); err != nil {
			s.log.ErrorContext(ctx, "patch stage status failed", "namespace", p.Namespace, "pipeline", p.Name, "error", err)
		}
	}
	return nil
}

// fill sets status.stages, status.workers and the WorkersReady condition of p from the pauses, the demand
// and the state of its managed Deployments.
func (s *StageStatusSyncer) fill(ctx context.Context, p *v1alpha1.Pipeline, pauses []QueuePause, demand map[string]StageDemand) error {
	managed := map[string]bool{}
	for _, stage := range workerDeploymentStages(p) {
		managed[stage.Name] = true
	}
	jobs := map[string]bool{}
	for _, stage := range workerJobStages(p) {
		jobs[stage.Name] = true
	}

	var stages []v1alpha1.StageStatus
	var notReady []string
	var ready, desired int32
	for _, stage := range p.Spec.Stages {
		entry := v1alpha1.StageStatus{Name: stage.Name}
		until, paused := queuePausedUntil(pauses, p, stage)
		if paused {
			pausedUntil := metav1.NewTime(until.UTC().Truncate(time.Second))
			entry.PausedUntil = &pausedUntil
		}
		if managed[stage.Name] {
			d, err := s.deployment(ctx, p, stage)
			if err != nil {
				return err
			}
			stageReady, stageDesired := int32(0), int32(0)
			if d != nil {
				stageDesired, stageReady = replicasOrDefault(d), d.Status.ReadyReplicas
			}
			open := demand[stageKey(p.Namespace, p.Name, stage.Name)]
			entry.DesiredReplicas, entry.ReadyReplicas = &stageDesired, &stageReady
			entry.QueuedTasks, entry.ActiveTasks = ptr(int32(open.Queued)), ptr(int32(open.Assigned)) //nolint:gosec // task counts fit int32
			ready, desired = ready+stageReady, desired+stageDesired
			switch {
			case d == nil:
				notReady = append(notReady, fmt.Sprintf("stage %s: deployment %s not found or not managed by this pipeline", stage.Name, workerResourceName(p.Name, stage.Name)))
			case stageReady < stageDesired:
				notReady = append(notReady, fmt.Sprintf("stage %s: %d/%d replicas ready", stage.Name, stageReady, stageDesired))
			}
		}
		if jobs[stage.Name] {
			// Job-mode stages have no replicas to report and take no part in WorkersReady.
			open := demand[stageKey(p.Namespace, p.Name, stage.Name)]
			entry.QueuedTasks, entry.ActiveTasks = ptr(int32(open.Queued)), ptr(int32(open.Assigned)) //nolint:gosec // task counts fit int32
		}
		if paused || managed[stage.Name] || jobs[stage.Name] {
			stages = append(stages, entry)
		}
	}
	p.Status.Stages = stages

	if len(managed) == 0 {
		p.Status.Workers = ""
		meta.RemoveStatusCondition(&p.Status.Conditions, workersReady)
		return nil
	}
	p.Status.Workers = fmt.Sprintf("%d/%d", ready, desired)
	cond := metav1.Condition{
		Type: workersReady, Status: metav1.ConditionTrue, Reason: "Ready",
		Message: "all managed workers are ready", ObservedGeneration: p.Generation,
	}
	if len(notReady) > 0 {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "NotReady", strings.Join(notReady, "; ")
	}
	meta.SetStatusCondition(&p.Status.Conditions, cond)
	return nil
}

// queuePausedUntil returns when the pause of the stage's queue in the pipeline ends, if the queue is paused.
func queuePausedUntil(pauses []QueuePause, p *v1alpha1.Pipeline, stage v1alpha1.Stage) (time.Time, bool) {
	for _, pause := range pauses {
		if pause.Namespace == p.Namespace && pause.Pipeline == p.Name && pause.Name == stage.Name {
			return pause.Until, true
		}
	}
	return time.Time{}, false
}

// deployment returns the managed Deployment of the stage, or nil when it does not exist or another owner controls it.
func (s *StageStatusSyncer) deployment(ctx context.Context, p *v1alpha1.Pipeline, stage v1alpha1.Stage) (*appsv1.Deployment, error) {
	var d appsv1.Deployment
	err := s.client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: workerResourceName(p.Name, stage.Name)}, &d)
	if apierrors.IsNotFound(err) || (err == nil && !metav1.IsControlledBy(&d, p)) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get deployment: %w", err)
	}
	return &d, nil
}

// replicasOrDefault is spec.replicas, which the API server defaults to 1 when unset.
func replicasOrDefault(d *appsv1.Deployment) int32 {
	if d.Spec.Replicas == nil {
		return 1
	}
	return *d.Spec.Replicas
}
