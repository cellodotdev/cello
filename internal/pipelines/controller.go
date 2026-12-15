package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// Recorder persists the orchestrator's view of pipelines.
type Recorder interface {
	Upsert(ctx context.Context, p Pipeline) error
	Delete(ctx context.Context, namespace, name string) error
}

// Reconciler mirrors Pipeline resources into the store and reports Accepted status.
type Reconciler struct {
	client  client.Client
	store   Recorder
	metrics *Metrics
	workers WorkerSettings
}

// NewReconciler returns a Reconciler that reads Pipelines through c, records them in s, reports
// whether each was accepted through m (nil records nothing) and runs the workers of stages with a
// worker block, rendered with ws.
func NewReconciler(c client.Client, s Recorder, m *Metrics, ws WorkerSettings) *Reconciler {
	return &Reconciler{client: c, store: s, metrics: m, workers: ws}
}

// Least privilege: every read goes through the manager's cache, which lists and watches, so no marker grants get.
// A ClusterRole is needed because the workers of a pipeline run in the pipeline's namespace, whatever it is.
// why: the controller watches Pipelines
// +kubebuilder:rbac:groups=cello.dev,resources=pipelines,verbs=list;watch
// why: the controller and the stage status syncer write status (controller.go Status().Update, stage_status.go Status().Patch)
// +kubebuilder:rbac:groups=cello.dev,resources=pipelines/status,verbs=update;patch
// why: managed worker Deployments: CreateOrUpdate, the autoscaler's replica patch and the cleanup delete
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=list;watch;create;update;patch;delete
// why: the autoscaler patches the deletion cost of the pods it wants to keep when it scales down
// +kubebuilder:rbac:groups="",resources=pods,verbs=list;watch;patch
// why: Job-mode stages: one Job per task, created by the autoscaler and deleted by the cleanup
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=list;watch;create;delete

// Reconcile records the Pipeline named by req, or removes its record once the resource is gone.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var p v1alpha1.Pipeline
	if err := r.client.Get(ctx, req.NamespacedName, &p); err != nil {
		if apierrors.IsNotFound(err) {
			if err := r.store.Delete(ctx, req.Namespace, req.Name); err != nil {
				return ctrl.Result{}, err
			}
			r.metrics.pipelineDeleted(req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("pipelines: get %s: %w", req.NamespacedName, err)
	}

	spec, err := json.Marshal(p.Spec)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("pipelines: marshal spec: %w", err)
	}

	accepted := metav1.Condition{
		Type:               "Accepted",
		Status:             metav1.ConditionTrue,
		Reason:             "Recorded",
		Message:            "pipeline recorded by the orchestrator",
		ObservedGeneration: p.Generation,
	}
	var nextRunAt *time.Time
	if p.Spec.Schedule != "" {
		next, err := nextRun(p.Spec.Schedule, time.Now())
		if err != nil {
			// Recorded without a schedule: the pipeline never runs until the spec is fixed.
			accepted.Status = metav1.ConditionFalse
			accepted.Reason = "InvalidSchedule"
			accepted.Message = err.Error()
		} else {
			nextRunAt = &next
		}
	}

	suspended := metav1.Condition{
		Type:               "Suspended",
		Status:             metav1.ConditionFalse,
		Reason:             "NotSuspended",
		Message:            "pipeline is not suspended",
		ObservedGeneration: p.Generation,
	}
	if p.Spec.Suspend {
		suspended.Status = metav1.ConditionTrue
		suspended.Reason = "Suspended"
		suspended.Message = "pipeline is suspended: no run starts"
		// The schedule was validated above. A suspended pipeline keeps no tick, so that resuming
		// takes the first cron time after the resume and no missed tick fires.
		nextRunAt = nil
	}

	err = r.store.Upsert(ctx, Pipeline{
		UID:        string(p.UID),
		Namespace:  p.Namespace,
		Name:       p.Name,
		Generation: p.Generation,
		Spec:       spec,
		NextRunAt:  nextRunAt,
		Acceptance: Acceptance{Status: string(accepted.Status), Reason: accepted.Reason, Message: accepted.Message},
	})
	if err != nil {
		return ctrl.Result{}, err
	}
	r.metrics.pipelineAccepted(p.Namespace, p.Name, accepted.Status == metav1.ConditionTrue)

	if err := r.reconcileWorkers(ctx, &p); err != nil {
		return ctrl.Result{}, err
	}

	meta.SetStatusCondition(&p.Status.Conditions, accepted)
	meta.SetStatusCondition(&p.Status.Conditions, suspended)
	p.Status.ObservedGeneration = p.Generation
	// Any error, conflicts included, makes controller-runtime requeue.
	if err := r.client.Status().Update(ctx, &p); err != nil {
		return ctrl.Result{}, fmt.Errorf("pipelines: update status %s: %w", req.NamespacedName, err)
	}
	return ctrl.Result{}, nil
}

// notManagedError says a Deployment with the name of a managed stage exists but another owner controls it.
type notManagedError struct{ namespace, name, pipeline string }

func (e *notManagedError) Error() string {
	return fmt.Sprintf("pipelines: deployment %s/%s is not managed by pipeline %s", e.namespace, e.name, e.pipeline)
}

// reconcileWorkers creates or updates the Deployment of each Deployment-mode worker stage of p and
// deletes the ones of stages that no longer have a worker block.
func (r *Reconciler) reconcileWorkers(ctx context.Context, p *v1alpha1.Pipeline) error {
	declared := map[string]bool{}
	for _, s := range workerDeploymentStages(p) {
		declared[s.Name] = true
		name := workerResourceName(p.Name, s.Name)
		err := r.reconcileWorkerDeployment(ctx, p, s, name)
		var taken *notManagedError
		if errors.As(err, &taken) || apierrors.IsAlreadyExists(err) {
			// A Deployment hidden from the label-filtered cache is the same case. Retrying cannot help.
			ctrl.LoggerFrom(ctx).Error(err, "worker deployment name is taken", "deployment", name)
			continue
		}
		if err != nil {
			return fmt.Errorf("pipelines: reconcile workers %s/%s: %w", p.Namespace, p.Name, err)
		}
	}

	var existing appsv1.DeploymentList
	selector := labels.SelectorFromSet(labels.Set{labelManagedBy: managedByValue, labelPipeline: shorten(p.Name, 63)})
	if err := r.client.List(ctx, &existing, client.InNamespace(p.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return fmt.Errorf("pipelines: list worker deployments %s/%s: %w", p.Namespace, p.Name, err)
	}
	for i := range existing.Items {
		d := &existing.Items[i]
		if declared[d.Labels[labelStage]] || !metav1.IsControlledBy(d, p) {
			continue
		}
		if err := r.client.Delete(ctx, d); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("pipelines: delete worker deployment %s/%s: %w", d.Namespace, d.Name, err)
		}
	}
	return r.deleteStaleWorkerJobs(ctx, p, selector)
}

// deleteStaleWorkerJobs deletes the Jobs of p whose stage is no longer a Job-mode worker stage, with their pods.
func (r *Reconciler) deleteStaleWorkerJobs(ctx context.Context, p *v1alpha1.Pipeline, selector labels.Selector) error {
	declared := map[string]bool{}
	for _, s := range workerJobStages(p) {
		declared[s.Name] = true
	}
	var jobs batchv1.JobList
	if err := r.client.List(ctx, &jobs, client.InNamespace(p.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return fmt.Errorf("pipelines: list worker jobs %s/%s: %w", p.Namespace, p.Name, err)
	}
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if declared[job.Labels[labelStage]] || !metav1.IsControlledBy(job, p) {
			continue
		}
		if err := r.client.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("pipelines: delete worker job %s/%s: %w", job.Namespace, job.Name, err)
		}
	}
	return nil
}

// reconcileWorkerDeployment makes the Deployment called name match stage s. It never writes spec.replicas of
// an existing Deployment: the autoscaler owns it.
func (r *Reconciler) reconcileWorkerDeployment(ctx context.Context, p *v1alpha1.Pipeline, s v1alpha1.Stage, name string) error {
	template, err := workerPodTemplate(p, s, r.workers)
	if err != nil {
		return err
	}
	hash := templateHash(template)
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: p.Namespace}}
	_, err = controllerutil.CreateOrUpdate(ctx, r.client, d, func() error {
		if !d.CreationTimestamp.IsZero() && !metav1.IsControlledBy(d, p) {
			return &notManagedError{namespace: p.Namespace, name: name, pipeline: p.Name}
		}
		if d.Labels == nil {
			d.Labels = map[string]string{}
		}
		for k, v := range workerLabels(p, s) {
			d.Labels[k] = v
		}
		if d.CreationTimestamp.IsZero() {
			d.Spec.Selector = &metav1.LabelSelector{MatchLabels: workerSelectorLabels(p, s)}
			d.Spec.Replicas = ptr(s.Worker.Replicas.Min)
		}
		d.Spec.RevisionHistoryLimit = ptr(int32(3))
		// A rollout adds pods before it removes any, so the stage never has fewer workers than the autoscaler asked for.
		maxSurge, maxUnavailable := intstr.FromString("25%"), intstr.FromInt32(0)
		d.Spec.Strategy = appsv1.DeploymentStrategy{
			Type:          appsv1.RollingUpdateDeploymentStrategyType,
			RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		}
		if d.Annotations[annotationTemplateHash] != hash {
			d.Spec.Template = template
			if d.Annotations == nil {
				d.Annotations = map[string]string{}
			}
			d.Annotations[annotationTemplateHash] = hash
		}
		return controllerutil.SetControllerReference(p, d, r.client.Scheme())
	})
	return err
}

func ptr[T any](v T) *T { return &v }

// SetupWithManager registers the reconciler with mgr. Only the deletion of an owned Deployment triggers a
// reconcile, which recreates it; the autoscaler's replica patches do not.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	onlyDeletes := predicate.Funcs{
		CreateFunc:  func(event.TypedCreateEvent[client.Object]) bool { return false },
		UpdateFunc:  func(event.TypedUpdateEvent[client.Object]) bool { return false },
		DeleteFunc:  func(event.TypedDeleteEvent[client.Object]) bool { return true },
		GenericFunc: func(event.TypedGenericEvent[client.Object]) bool { return false },
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.Pipeline{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&appsv1.Deployment{}, builder.WithPredicates(onlyDeletes)).
		Named("pipeline").
		Complete(r)
}
