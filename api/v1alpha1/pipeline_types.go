package v1alpha1

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Duration is a Go duration string (`30s`, `5m`, `1h30m`) of at least one second.
// +kubebuilder:validation:MaxLength=32
// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1s')",message="must be a duration of at least 1s"
type Duration string

// Parse returns the duration d denotes.
func (d Duration) Parse() (time.Duration, error) {
	return time.ParseDuration(string(d))
}

// BackoffType says how the delay before a retry grows.
// +kubebuilder:validation:Enum=Fixed;Exponential
type BackoffType string

const (
	// BackoffFixed waits Initial before every retry.
	BackoffFixed BackoffType = "Fixed"
	// BackoffExponential doubles the wait after every attempt, up to Max.
	BackoffExponential BackoffType = "Exponential"
)

// Backoff is the delay between attempts of a failed task.
// +kubebuilder:validation:XValidation:rule="!has(self.max) || self.type == 'Exponential'",message="max is only allowed with type Exponential"
// +kubebuilder:validation:XValidation:rule="!has(self.max) || duration(self.max) >= duration(self.initial)",message="max must be at least initial"
type Backoff struct {
	// Type is Fixed or Exponential.
	Type BackoffType `json:"type"`

	// Initial is the delay before the second attempt.
	Initial Duration `json:"initial"`

	// Max caps an Exponential delay. Without it the delay is capped at 30 days.
	// +optional
	Max Duration `json:"max,omitempty"`
}

// Retry says how often a failed task of a stage is delivered again.
type Retry struct {
	// MaxAttempts is the number of counted deliveries a task may use.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	MaxAttempts int32 `json:"maxAttempts"`

	// Backoff delays the retries. Without it a task is retried at once.
	// +optional
	Backoff *Backoff `json:"backoff,omitempty"`
}

// ConcurrencyPolicy says what happens when a scheduled run is due while an earlier run of the pipeline is still running.
// +kubebuilder:validation:Enum=Forbid;Allow
type ConcurrencyPolicy string

const (
	// ForbidConcurrent skips the due run.
	ForbidConcurrent ConcurrencyPolicy = "Forbid"
	// AllowConcurrent starts the due run alongside the running one.
	AllowConcurrent ConcurrencyPolicy = "Allow"
)

// FanOut says how a stage splits its input into tasks.
// +kubebuilder:validation:Enum=PerItem;PerAvailableWorker
type FanOut string

const (
	// FanOutPerItem concatenates the previous stage's output arrays and creates one task per BatchSize items.
	FanOutPerItem FanOut = "PerItem"

	// FanOutPerAvailableWorker splits the previous stage's output array into one batch per available worker of the stage;
	// for a stage with worker, replicas.max × capacity.
	// It is deprecated (ADR-0005): the batch count depends on which workers are registered when the stage
	// is queued. New pipelines use FanOutPerItem with MaxParallel. Not a Go "Deprecated:" notice, because
	// the orchestrator itself still implements the mode.
	FanOutPerAvailableWorker FanOut = "PerAvailableWorker"
)

// RateLimitPause is how long a stage queue pauses when a worker reports provider throttling. The first
// pause lasts Initial; every further pause doubles, up to Max, until a task claimed after a pause succeeds.
// +kubebuilder:validation:XValidation:rule="duration(self.max) >= duration(self.initial)",message="max must be at least initial"
type RateLimitPause struct {
	// Initial is the length of the first pause.
	Initial Duration `json:"initial"`

	// Max caps the doubling.
	Max Duration `json:"max"`
}

// RateLimit limits how fast the tasks of a stage queue are claimed and lets workers pause the queue.
// +kubebuilder:validation:XValidation:rule="has(self.max) == has(self.period)",message="max and period are set together"
// +kubebuilder:validation:XValidation:rule="has(self.max) || has(self.pause)",message="a rateLimit sets max and period, or pause"
type RateLimit struct {
	// Max is the number of claims allowed in any interval of length Period.
	// +optional
	// +kubebuilder:validation:Minimum=1
	Max *int32 `json:"max,omitempty"`

	// Period is the length of the interval Max applies to.
	// +optional
	Period Duration `json:"period,omitempty"`

	// Pause lets workers pause the stage queue with a retry result carrying pauseStage.
	// +optional
	Pause *RateLimitPause `json:"pause,omitempty"`
}

// HistoryLimit says how many finished runs of a pipeline are kept.
// +kubebuilder:validation:XValidation:rule="has(self.succeeded) || has(self.failed)",message="historyLimit sets succeeded, failed or both"
type HistoryLimit struct {
	// Succeeded is how many of the newest succeeded runs are kept.
	// +optional
	// +kubebuilder:validation:Minimum=0
	Succeeded *int32 `json:"succeeded,omitempty"`

	// Failed is how many of the newest failed and cancelled runs are kept.
	// +optional
	// +kubebuilder:validation:Minimum=0
	Failed *int32 `json:"failed,omitempty"`
}

// FailurePolicy says what a failed task means for the run.
// +kubebuilder:validation:Enum=FailFast;Continue
type FailurePolicy string

const (
	// FailFast fails the run as soon as one task of the stage ends failed.
	FailFast FailurePolicy = "FailFast"
	// FailContinue waits until every task of the stage is succeeded or failed, then fails the run only
	// if more than MaxFailedPercent of the tasks failed.
	FailContinue FailurePolicy = "Continue"
)

// WorkerReplicas bounds the pods of a managed stage; the autoscaler keeps the count between them.
// +kubebuilder:validation:XValidation:rule="self.min <= self.max",message="min must be at most max"
type WorkerReplicas struct {
	// Min is the fewest pods, also while the stage has no tasks. 0 lets the stage scale to zero.
	// +kubebuilder:validation:Minimum=0
	Min int32 `json:"min"`

	// Max is the most pods.
	// +kubebuilder:validation:Minimum=1
	Max int32 `json:"max"`
}

// WorkerMode says how the orchestrator runs a stage's worker pods.
// +kubebuilder:validation:Enum=Deployment;Job
type WorkerMode string

const (
	// WorkerModeDeployment runs the pods as one Deployment per stage whose replicas follow the queue.
	WorkerModeDeployment WorkerMode = "Deployment"
	// WorkerModeJob runs one Job, and so one pod, per queued task, at most MaxParallel at a time. The image's
	// worker must register with the single-task lifecycle.
	WorkerModeJob WorkerMode = "Job"
)

// StageWorker declares the worker pods the orchestrator runs for a stage.
// +kubebuilder:validation:XValidation:rule="self.mode == 'Job' || has(self.replicas)",message="replicas is required with mode Deployment"
// +kubebuilder:validation:XValidation:rule="self.mode != 'Job' || !has(self.replicas)",message="replicas is not allowed with mode Job"
// +kubebuilder:validation:XValidation:rule="self.mode != 'Job' || !has(self.capacity) || self.capacity == 1",message="capacity must be 1 with mode Job"
type StageWorker struct {
	// Mode says how the pods run: Deployment (default) keeps a pool whose size follows the queue; Job starts
	// one pod per queued task, for workers that handle one task and exit.
	// +optional
	// +kubebuilder:default=Deployment
	Mode WorkerMode `json:"mode,omitempty"`

	// Replicas bounds the replicas of the stage's Deployment. Required with mode Deployment, not allowed with mode Job.
	// +optional
	Replicas *WorkerReplicas `json:"replicas,omitempty"`

	// Capacity is how many tasks one pod works at once. It is injected as CELLO_WORKER_CAPACITY. Defaults to 1; must be 1 with mode Job.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1024
	Capacity *int32 `json:"capacity,omitempty"`

	// Env sets environment variables of the worker container; the orchestrator's own CELLO_* variables win.
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom sets the sources of the worker container's environment variables.
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// Resources sets the worker container's resource requests and limits.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// ServiceAccountName sets the service account the worker pods run as.
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// ImagePullSecrets sets the secrets the kubelet uses to pull the stage image.
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// NodeSelector restricts the nodes the worker pods may run on.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations lets the worker pods run on tainted nodes.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// TerminationGracePeriodSeconds sets how long a stopping worker pod may drain before it is killed.
	// +optional
	// +kubebuilder:validation:Minimum=0
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`

	// PodLabels adds labels to the worker pods; the orchestrator's own labels win.
	// +optional
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// PodAnnotations adds annotations to the worker pods.
	// +optional
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// PodSecurityContext replaces the pod security context the orchestrator sets by default (non-root as uid and
	// gid 65532, the runtime's default seccomp profile); it is not merged with it. Set it for an image that
	// needs another user.
	// +optional
	PodSecurityContext *corev1.PodSecurityContext `json:"podSecurityContext,omitempty"`

	// SecurityContext replaces the container security context the orchestrator sets by default (no privilege
	// escalation, a read-only root filesystem, all capabilities dropped); it is not merged with it. Set it for an
	// image that writes outside /tmp.
	// +optional
	SecurityContext *corev1.SecurityContext `json:"securityContext,omitempty"`
}

// Stage is one step of a Pipeline, run by the workers registered for its name.
// +kubebuilder:validation:XValidation:rule="!has(self.batchSize) || (has(self.fanOut) && self.fanOut == 'PerItem')",message="batchSize is only allowed with fanOut: PerItem"
// +kubebuilder:validation:XValidation:rule="!has(self.failurePolicy) || self.failurePolicy != 'Continue' || has(self.fanOut)",message="failurePolicy Continue is only allowed on a stage with fanOut"
// +kubebuilder:validation:XValidation:rule="!has(self.maxFailedPercent) || (has(self.failurePolicy) && self.failurePolicy == 'Continue')",message="maxFailedPercent is only allowed with failurePolicy: Continue"
// +kubebuilder:validation:XValidation:rule="!has(self.worker) || self.worker.mode != 'Job' || has(self.maxParallel)",message="maxParallel is required with worker mode Job"
type Stage struct {
	// Name identifies the stage within the pipeline. It is also the task name
	// the stage's workers register (worker protocol v1).
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`

	// Image is the container image that runs the stage.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Command overrides the image entrypoint.
	// +optional
	Command []string `json:"command,omitempty"`

	// FanOut splits the previous stage's output arrays into tasks: one per BatchSize items (PerItem)
	// or one per available worker (PerAvailableWorker, deprecated; for a stage with worker, replicas.max × capacity).
	// +optional
	FanOut FanOut `json:"fanOut,omitempty"`

	// BatchSize is the number of items in each task of a PerItem stage. Defaults to 1.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	BatchSize *int32 `json:"batchSize,omitempty"`

	// MaxParallel limits how many tasks of the stage are assigned at once, across runs. Without it there is no limit.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxParallel *int32 `json:"maxParallel,omitempty"`

	// Retry delivers a failed task again. Without it the first failure is final.
	// +optional
	Retry *Retry `json:"retry,omitempty"`

	// FailurePolicy says what a failed task means for the run. Defaults to FailFast.
	// +optional
	// +kubebuilder:default=FailFast
	FailurePolicy FailurePolicy `json:"failurePolicy,omitempty"`

	// MaxFailedPercent is the share of the stage's tasks, 0 to 100, that may fail with failurePolicy
	// Continue before the run fails. Defaults to 100.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxFailedPercent *int32 `json:"maxFailedPercent,omitempty"`

	// RateLimit limits the claims of the stage's tasks and lets workers pause the stage.
	// +optional
	RateLimit *RateLimit `json:"rateLimit,omitempty"`

	// Timeout limits one delivery of a task of the stage, measured from the claim. An expired
	// delivery is handled like a retryable failure with message "timeout".
	// +optional
	Timeout Duration `json:"timeout,omitempty"`

	// Worker makes the orchestrator run the stage's workers: one Deployment per stage, scaled on queue depth.
	// Without it, workers are run by hand and no Deployment is created.
	// +optional
	Worker *StageWorker `json:"worker,omitempty"`
}

// PipelineSpec is the desired state of a Pipeline.
type PipelineSpec struct {
	// Schedule is a cron expression (minute hour day-of-month month day-of-week),
	// evaluated in UTC. A pipeline without a schedule is never run.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Schedule string `json:"schedule,omitempty"`

	// Suspend stops schedule ticks from starting runs and the trigger endpoint from accepting new runs.
	// Ticks are not saved up: after resuming, the next run is the first cron time after the resume.
	// Runs that are already running keep their assigned tasks; their queued tasks wait until the pipeline is
	// resumed, and managed workers scale to zero once nothing is assigned.
	// +optional
	// +kubebuilder:default=false
	Suspend bool `json:"suspend,omitempty"`

	// HistoryLimit keeps only the newest finished runs of an outcome. For an outcome it sets, the
	// orchestrator-wide retention age does not apply. Without it the retention age applies.
	// +optional
	HistoryLimit *HistoryLimit `json:"historyLimit,omitempty"`

	// ConcurrencyPolicy says what happens when a run is due while an earlier run is still running.
	// +optional
	// +kubebuilder:default=Forbid
	ConcurrencyPolicy ConcurrencyPolicy `json:"concurrencyPolicy,omitempty"`

	// RunTimeout limits a run, measured from its start. An expired run ends failed with message "run timeout".
	// +optional
	RunTimeout Duration `json:"runTimeout,omitempty"`

	// Stages run in order; each completes durably before the next starts.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="!has(self[0].fanOut)",message="the first stage cannot fan out"
	// +listType=map
	// +listMapKey=name
	Stages []Stage `json:"stages"`
}

// StageStatus is what the orchestrator reports about one stage.
type StageStatus struct {
	// Name is a stage name of the pipeline.
	Name string `json:"name"`

	// PausedUntil is when the pause of the stage's queue ends; absent when the queue is not paused.
	// +optional
	PausedUntil *metav1.Time `json:"pausedUntil,omitempty"`

	// DesiredReplicas is the replica count the autoscaler set on the stage's managed Deployment.
	// Absent for a stage without a Deployment.
	// +optional
	DesiredReplicas *int32 `json:"desiredReplicas,omitempty"`

	// ReadyReplicas is how many pods of the stage's managed Deployment are ready. Absent for a stage
	// without a Deployment.
	// +optional
	ReadyReplicas *int32 `json:"readyReplicas,omitempty"`

	// QueuedTasks is how many tasks of the stage wait in its queue. Absent for a stage without managed workers.
	// +optional
	QueuedTasks *int32 `json:"queuedTasks,omitempty"`

	// ActiveTasks is how many tasks of the stage are assigned to workers. Absent for a stage without managed workers.
	// +optional
	ActiveTasks *int32 `json:"activeTasks,omitempty"`
}

// PipelineStatus is the observed state of a Pipeline.
type PipelineStatus struct {
	// ObservedGeneration is the metadata.generation the orchestrator last processed.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions report the orchestrator's view of the pipeline.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Stages reports the stages that have status to report, one entry per stage.
	// +optional
	// +listType=map
	// +listMapKey=name
	Stages []StageStatus `json:"stages,omitempty"`

	// Workers is the ready and desired replicas summed over the managed stages, as ready/desired.
	// Empty for a pipeline without managed Deployments.
	// +optional
	Workers string `json:"workers,omitempty"`
}

// Pipeline is a durable multi-stage pipeline definition.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=pl
// +kubebuilder:printcolumn:name="Schedule",type=string,JSONPath=".spec.schedule"
// +kubebuilder:printcolumn:name="Suspended",type=boolean,JSONPath=".spec.suspend"
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=".status.conditions[?(@.type==\"Accepted\")].status"
// +kubebuilder:printcolumn:name="WorkersReady",type=string,JSONPath=".status.conditions[?(@.type==\"WorkersReady\")].status"
// +kubebuilder:printcolumn:name="Workers",type=string,JSONPath=".status.workers"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type Pipeline struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	Spec   PipelineSpec   `json:"spec"`
	Status PipelineStatus `json:"status,omitzero"`
}

// PipelineList is a list of Pipelines.
//
// +kubebuilder:object:root=true
type PipelineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Pipeline `json:"items"`
}
