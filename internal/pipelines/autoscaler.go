package pipelines

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// StageDemand is the open work of one stage queue.
type StageDemand struct {
	Namespace, Pipeline, Stage string
	Queued, Assigned           int
}

// DemandReader reads the open tasks of the stage queues. internal/app adapts the task queue to it.
type DemandReader interface {
	StageDemand(ctx context.Context) ([]StageDemand, error)
	// ActiveTasksByWorker returns, for each registered worker named in names, its assigned tasks. A name
	// without a registered worker is absent.
	ActiveTasksByWorker(ctx context.Context, names []string) (map[string]int, error)
}

// podDeletionCost is the annotation the ReplicaSet controller reads to pick the pods a scale-down removes
// first: the lower the cost, the sooner.
const podDeletionCost = "controller.kubernetes.io/pod-deletion-cost"

const (
	// jobGrace is how long a Job's pod may stay unregistered before an idle Job counts as stuck.
	jobGrace = time.Minute
	// jobVisibilityGrace is how long a created Job is counted although the cache does not list it.
	jobVisibilityGrace = time.Minute
)

// AutoscalerConfig holds what NewAutoscaler needs. Interval is the tick, Cooldown how long a higher replica
// count must be unneeded before the autoscaler lowers it (0: at once). Workers and JobTTL render the Jobs of
// Job-mode stages. Metrics may be nil.
type AutoscalerConfig struct {
	Client   client.Client
	Demand   DemandReader
	Interval time.Duration
	Cooldown time.Duration
	Now      func() time.Time
	Metrics  *Metrics
	Log      *slog.Logger
	Workers  WorkerSettings
	JobTTL   time.Duration
}

// Autoscaler sets spec.replicas of the managed worker Deployments from the depth of their queues (ADR-0013).
// It is the only writer of spec.replicas; the reconciler writes the pod template.
type Autoscaler struct {
	client   client.Client
	demand   DemandReader
	interval time.Duration
	cooldown time.Duration
	now      func() time.Time
	metrics  *Metrics
	log      *slog.Logger
	wake     chan struct{}
	workers  WorkerSettings
	jobTTL   time.Duration

	// lastNeeded is when the current replica count of a stage ("namespace/pipeline/stage") was last needed.
	// Only the Start goroutine uses it (tests call Scale one at a time), so it needs no lock.
	lastNeeded map[string]time.Time

	// createdJobs are the Jobs a pass created that the cached client may not list yet, by stage key and Job name.
	// Without them the next pass, which a task change wakes within milliseconds, would start the Jobs again.
	// Same goroutine rule as lastNeeded.
	createdJobs map[string]map[string]time.Time
}

// NewAutoscaler returns an Autoscaler that scales every c.Interval and whenever Wake is called.
func NewAutoscaler(c AutoscalerConfig) *Autoscaler {
	return &Autoscaler{
		client: c.Client, demand: c.Demand, interval: c.Interval, cooldown: c.Cooldown, now: c.Now,
		metrics: c.Metrics, log: c.Log, wake: make(chan struct{}, 1), lastNeeded: map[string]time.Time{}, createdJobs: map[string]map[string]time.Time{},
		workers: c.Workers, jobTTL: c.JobTTL,
	}
}

// NeedLeaderElection makes the autoscaler run on the leader only.
func (*Autoscaler) NeedLeaderElection() bool { return true }

// Wake makes the autoscaler run a pass now instead of at the next interval. It never blocks.
func (a *Autoscaler) Wake() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// Start scales every interval and whenever Wake is called, until ctx is done. It is a controller-runtime
// manager Runnable.
func (a *Autoscaler) Start(ctx context.Context) error {
	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		case <-a.wake:
		}
		if err := a.Scale(ctx); err != nil {
			a.log.ErrorContext(ctx, "worker autoscale pass failed", "error", err)
		}
	}
}

// desiredReplicas is the replica count a stage's queue calls for: enough pods of the stage's capacity for the
// queued and assigned tasks (at most maxParallel of them), within the declared bounds.
func desiredReplicas(s v1alpha1.Stage, d StageDemand) int32 {
	capacity := 1
	if s.Worker.Capacity != nil {
		capacity = int(*s.Worker.Capacity)
	}
	demand := d.Queued + d.Assigned
	if s.MaxParallel != nil {
		// Tasks beyond maxParallel stay queued however many pods there are.
		demand = min(demand, int(*s.MaxParallel))
	}
	needed := (demand + capacity - 1) / capacity
	return int32(min(max(needed, int(s.Worker.Replicas.Min)), int(s.Worker.Replicas.Max))) //nolint:gosec // bounded by Replicas.Max
}

// Scale runs one pass over the Deployment-mode worker stages of every pipeline. A failure of one stage is
// logged and does not stop the others; the first one is returned after the pass.
func (a *Autoscaler) Scale(ctx context.Context) error {
	open, err := a.demand.StageDemand(ctx)
	if err != nil {
		return fmt.Errorf("pipelines: autoscale: read demand: %w", err)
	}
	demand := make(map[string]StageDemand, len(open))
	for _, d := range open {
		demand[stageKey(d.Namespace, d.Pipeline, d.Stage)] = d
	}
	var pipelines v1alpha1.PipelineList
	if err := a.client.List(ctx, &pipelines); err != nil {
		return fmt.Errorf("pipelines: autoscale: list pipelines: %w", err)
	}

	now := a.now()
	seen := map[string]bool{}
	var samples []prometheus.Metric
	var first error
	for i := range pipelines.Items {
		p := &pipelines.Items[i]
		for _, s := range workerDeploymentStages(p) {
			key := stageKey(p.Namespace, p.Name, s.Name)
			seen[key] = true
			stageSamples, err := a.scaleStage(ctx, now, p, s, demand[key], key)
			if err != nil {
				a.log.ErrorContext(ctx, "scale worker deployment failed", "namespace", p.Namespace, "pipeline", p.Name, "stage", s.Name, "error", err)
				if first == nil {
					first = err
				}
				continue
			}
			samples = append(samples, stageSamples...)
		}
		for _, s := range workerJobStages(p) {
			if err := a.launchJobs(ctx, p, s, demand[stageKey(p.Namespace, p.Name, s.Name)]); err != nil {
				a.log.ErrorContext(ctx, "launch worker jobs failed", "namespace", p.Namespace, "pipeline", p.Name, "stage", s.Name, "error", err)
				if first == nil {
					first = err
				}
			}
		}
	}
	for key := range a.lastNeeded {
		if !seen[key] {
			delete(a.lastNeeded, key)
		}
	}
	if first != nil {
		return first
	}
	a.metrics.setWorkerReplicas(samples)
	return nil
}

func stageKey(namespace, pipeline, stage string) string {
	return namespace + "/" + pipeline + "/" + stage
}

// scaleStage sets the replicas of one stage's Deployment and returns the stage's metric samples. A Deployment
// that does not exist yet, or that another owner controls, is left to the reconciler and yields no samples.
func (a *Autoscaler) scaleStage(ctx context.Context, now time.Time, p *v1alpha1.Pipeline, s v1alpha1.Stage, d StageDemand, key string) ([]prometheus.Metric, error) {
	var dep appsv1.Deployment
	err := a.client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: workerResourceName(p.Name, s.Name)}, &dep)
	if apierrors.IsNotFound(err) || (err == nil && !metav1.IsControlledBy(&dep, p)) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get deployment: %w", err)
	}

	desired := desiredReplicas(s, d)
	current := replicasOrDefault(&dep)
	if p.Spec.Suspend {
		// A suspended pipeline's queued tasks are held, so only the assigned ones need pods; they finish, then the
		// stage goes to zero whatever min says. No cooldown: nothing new will arrive.
		desired = 0
		if d.Assigned > 0 {
			desired = current
		}
	}
	if _, ok := a.lastNeeded[key]; !ok || desired >= current || p.Spec.Suspend {
		a.lastNeeded[key] = now
	}
	target := current
	if desired > current || (desired < current && (p.Spec.Suspend || now.Sub(a.lastNeeded[key]) >= a.cooldown)) {
		target = desired
	}
	if target < current {
		if err := a.preferIdlePods(ctx, &dep); err != nil {
			return nil, err
		}
	}
	if target != current {
		base := dep.DeepCopy()
		dep.Spec.Replicas = &target
		if err := a.client.Patch(ctx, &dep, client.MergeFrom(base)); err != nil {
			return nil, fmt.Errorf("patch replicas: %w", err)
		}
	}
	return a.metrics.workerReplicaSamples(p.Namespace, p.Name, s.Name, target, dep.Status.AvailableReplicas, s.Worker.Replicas.Max, d.Queued), nil
}

// preferIdlePods sets the deletion cost of each pod of the Deployment to its worker's assigned tasks, so that a
// scale-down removes the idle pods and leaves the busy ones to finish. A pod's name is its worker's name.
func (a *Autoscaler) preferIdlePods(ctx context.Context, dep *appsv1.Deployment) error {
	var pods corev1.PodList
	err := a.client.List(ctx, &pods, client.InNamespace(dep.Namespace), client.MatchingLabels(dep.Spec.Selector.MatchLabels))
	if err != nil {
		return fmt.Errorf("list pods: %w", err)
	}
	names := make([]string, len(pods.Items))
	for i := range pods.Items {
		names[i] = pods.Items[i].Name
	}
	active, err := a.demand.ActiveTasksByWorker(ctx, names)
	if err != nil {
		return fmt.Errorf("read active tasks: %w", err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		cost := strconv.Itoa(active[pod.Name])
		if pod.Annotations[podDeletionCost] == cost {
			continue
		}
		base := pod.DeepCopy()
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		pod.Annotations[podDeletionCost] = cost
		if err := a.client.Patch(ctx, pod, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("patch pod %s: %w", pod.Name, err)
		}
	}
	return nil
}

// launchJobs keeps the number of active Jobs of a Job-mode stage at the number of tasks that can run now: the
// queued and assigned ones, at most maxParallel, none while the pipeline is suspended. Each Job runs one
// single-task worker pod that takes one task and exits.
func (a *Autoscaler) launchJobs(ctx context.Context, p *v1alpha1.Pipeline, s v1alpha1.Stage, d StageDemand) error {
	want := 0
	if !p.Spec.Suspend {
		want = min(d.Queued+d.Assigned, int(*s.MaxParallel))
	}
	key := stageKey(p.Namespace, p.Name, s.Name)
	active, listed, err := a.activeJobs(ctx, p, s)
	if err != nil {
		return err
	}
	// A Job created by an earlier pass that the cache does not list yet is as active as a listed one.
	pending := a.createdJobs[key]
	for name, at := range pending {
		if listed[name] || a.now().Sub(at) > jobVisibilityGrace {
			delete(pending, name)
		}
	}
	for range want - len(active) - len(pending) {
		job, err := workerJob(p, s, a.workers, a.jobTTL)
		if err != nil {
			return err
		}
		if err := controllerutil.SetControllerReference(p, job, a.client.Scheme()); err != nil {
			return fmt.Errorf("own job: %w", err)
		}
		if err := a.client.Create(ctx, job); err != nil {
			return fmt.Errorf("create job: %w", err)
		}
		if a.createdJobs[key] == nil {
			a.createdJobs[key] = map[string]time.Time{}
		}
		a.createdJobs[key][job.Name] = a.now()
	}
	if surplus := len(active) + len(pending) - want; surplus > 0 {
		return a.deleteIdleJobs(ctx, active, surplus)
	}
	return nil
}

// activeJobs returns the Jobs of the stage that the pipeline controls and that are neither finished nor being
// deleted, and the names of all the Jobs the list holds.
func (a *Autoscaler) activeJobs(ctx context.Context, p *v1alpha1.Pipeline, s v1alpha1.Stage) (active []batchv1.Job, listed map[string]bool, err error) {
	var jobs batchv1.JobList
	err = a.client.List(ctx, &jobs, client.InNamespace(p.Namespace), client.MatchingLabels(workerSelectorLabels(p, s)))
	if err != nil {
		return nil, nil, fmt.Errorf("list jobs: %w", err)
	}
	listed = make(map[string]bool, len(jobs.Items))
	for _, job := range jobs.Items {
		listed[job.Name] = true
		if metav1.IsControlledBy(&job, p) && job.DeletionTimestamp.IsZero() && !jobFinished(&job) {
			active = append(active, job)
		}
	}
	return active, listed, nil
}

// jobFinished reports whether the Job completed or failed.
func jobFinished(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// deleteIdleJobs deletes up to n of the Jobs, newest first, whose workers are idle: a pod that registered as a
// worker with no assigned task waits for a task that no longer exists, and so does a pod that has not registered
// for jobGrace. A Job whose pod works on a task is left to finish, and so is one whose pod has just finished its task
// and is exiting: it completes, or fails, by itself, and deleting it would hide how.
func (a *Autoscaler) deleteIdleJobs(ctx context.Context, active []batchv1.Job, n int) error {
	slices.SortFunc(active, func(x, y batchv1.Job) int { return y.CreationTimestamp.Compare(x.CreationTimestamp.Time) })
	for i := range active {
		if n == 0 {
			break
		}
		job := &active[i]
		var pods corev1.PodList
		err := a.client.List(ctx, &pods, client.InNamespace(job.Namespace), client.MatchingLabels{"batch.kubernetes.io/job-name": job.Name})
		if err != nil {
			return fmt.Errorf("list pods of job %s: %w", job.Name, err)
		}
		names := make([]string, len(pods.Items))
		for j := range pods.Items {
			names[j] = pods.Items[j].Name
		}
		registered, err := a.demand.ActiveTasksByWorker(ctx, names)
		if err != nil {
			return fmt.Errorf("read active tasks of job %s: %w", job.Name, err)
		}
		idle := true
		for _, name := range names {
			if registered[name] > 0 {
				idle = false
			}
		}
		if !idle || (len(registered) == 0 && a.now().Sub(job.CreationTimestamp.Time) < jobGrace) {
			continue
		}
		if err := a.client.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete job %s: %w", job.Name, err)
		}
		n--
	}
	return nil
}
