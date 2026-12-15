package pipelines

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

type fakeDemand struct {
	demand []StageDemand
	active map[string]int // by worker name
}

func (f *fakeDemand) StageDemand(context.Context) ([]StageDemand, error) { return f.demand, nil }

func (f *fakeDemand) ActiveTasksByWorker(context.Context, []string) (map[string]int, error) {
	return f.active, nil
}

// scalerFixture is an autoscaler over the envtest API server with a fake demand and clock and a cooldown of
// one minute; a test may set f.scaler.cooldown.
type scalerFixture struct {
	scaler  *Autoscaler
	demand  *fakeDemand
	now     time.Time
	metrics *prometheus.Registry
}

func newScalerFixture(t *testing.T) *scalerFixture {
	t.Helper()
	f := &scalerFixture{demand: &fakeDemand{}, now: time.Unix(1_700_000_000, 0), metrics: prometheus.NewRegistry()}
	f.scaler = NewAutoscaler(AutoscalerConfig{
		Client: k8sClient, Demand: f.demand, Interval: time.Hour, Cooldown: time.Minute,
		Now: func() time.Time { return f.now }, Metrics: NewMetrics(f.metrics),
		Log: slog.New(slog.DiscardHandler),
	})
	return f
}

func (f *scalerFixture) scale(t *testing.T) {
	t.Helper()
	if err := f.scaler.Scale(t.Context()); err != nil {
		t.Fatalf("Scale: %v", err)
	}
}

// createWorkerPipeline creates a pipeline with one worker stage and waits for its Deployment.
func createWorkerPipeline(t *testing.T, name string, s v1alpha1.Stage) {
	t.Helper()
	p := newPipeline(name, s)
	if err := k8sClient.Create(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the worker Deployment", func() bool { _, ok := getWorkerDeployment(t, name, s.Name); return ok })
}

func replicasOf(t *testing.T, pipeline string) int32 {
	t.Helper()
	d, ok := getWorkerDeployment(t, pipeline, "fetch")
	if !ok || d.Spec.Replicas == nil {
		t.Fatalf("no Deployment with replicas for %s", pipeline)
	}
	return *d.Spec.Replicas
}

func setReplicas(t *testing.T, pipeline string, n int32) {
	t.Helper()
	d, _ := getWorkerDeployment(t, pipeline, "fetch")
	patch := client.MergeFrom(d.DeepCopy())
	d.Spec.Replicas = &n
	if err := k8sClient.Patch(t.Context(), &d, patch); err != nil {
		t.Fatal(err)
	}
}

// workerSeries returns the managed worker gauges of one pipeline's stage by metric name.
func workerSeries(t *testing.T, reg *prometheus.Registry, pipeline, stage string) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["pipeline"] == pipeline && labels["task_name"] == stage {
				out[f.GetName()] = m.GetGauge().GetValue()
			}
		}
	}
	return out
}

func TestAutoscalerScalesUpToDemandWithinMax(t *testing.T) {
	s := workerStage("fetch", "example/fetch", 0, 10) // capacity 2
	createWorkerPipeline(t, "as-up", s)
	f := newScalerFixture(t)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: "as-up", Stage: "fetch", Queued: 100}}

	f.scale(t)

	if got := replicasOf(t, "as-up"); got != 10 {
		t.Fatalf("replicas = %d, want 10 (100 tasks at capacity 2, capped by max)", got)
	}
	got := workerSeries(t, f.metrics, "as-up", "fetch")
	want := map[string]float64{
		"cello_worker_replicas_desired":   10,
		"cello_worker_replicas_available": 0,
		"cello_worker_replicas_max":       10,
		"cello_worker_queued_tasks":       100,
	}
	for name, v := range want {
		if got[name] != v {
			t.Errorf("%s = %v, want %v (all: %v)", name, got[name], v, got)
		}
	}
}

func TestAutoscalerCapsDemandByMaxParallel(t *testing.T) {
	s := workerStage("fetch", "example/fetch", 0, 10)
	s.Worker.Capacity = ptr(int32(4))
	s.MaxParallel = ptr(int32(8))
	createWorkerPipeline(t, "as-parallel", s)
	f := newScalerFixture(t)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: "as-parallel", Stage: "fetch", Queued: 100}}

	f.scale(t)

	if got := replicasOf(t, "as-parallel"); got != 2 {
		t.Fatalf("replicas = %d, want 2: at most maxParallel 8 tasks run at once, 4 per pod", got)
	}
}

func TestAutoscalerScalesDownOnlyAfterCooldown(t *testing.T) {
	createWorkerPipeline(t, "as-down", workerStage("fetch", "example/fetch", 0, 3))
	setReplicas(t, "as-down", 1)
	f := newScalerFixture(t)

	for _, step := range []struct {
		after time.Duration
		want  int32
	}{{0, 1}, {59 * time.Second, 1}, {60 * time.Second, 0}} {
		f.now = time.Unix(1_700_000_000, 0).Add(step.after)
		f.scale(t)
		if got := replicasOf(t, "as-down"); got != step.want {
			t.Fatalf("replicas %s after the first pass = %d, want %d", step.after, got, step.want)
		}
	}
}

func TestAutoscalerScalesUpAtOnceAndResetsCooldown(t *testing.T) {
	createWorkerPipeline(t, "as-reset", workerStage("fetch", "example/fetch", 0, 4))
	setReplicas(t, "as-reset", 2)
	f := newScalerFixture(t)
	t0 := time.Unix(1_700_000_000, 0)

	f.now = t0
	f.scale(t) // nothing queued: the cooldown starts
	f.now = t0.Add(50 * time.Second)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: "as-reset", Stage: "fetch", Assigned: 4}}
	f.scale(t) // the current count is needed again: the cooldown restarts
	f.demand.demand = nil
	f.now = t0.Add(70 * time.Second)
	f.scale(t)

	if got := replicasOf(t, "as-reset"); got != 2 {
		t.Fatalf("replicas = %d, want 2: the demand at +50s restarts the cooldown", got)
	}
	f.now = t0.Add(110 * time.Second)
	f.scale(t)
	if got := replicasOf(t, "as-reset"); got != 0 {
		t.Fatalf("replicas = %d, want 0 a cooldown after the last demand", got)
	}
}

func TestAutoscalerPrefersIdlePods(t *testing.T) {
	s := workerStage("fetch", "example/fetch", 0, 4)
	s.Worker.Capacity = ptr(int32(1))
	createWorkerPipeline(t, "as-idle", s)
	setReplicas(t, "as-idle", 4)
	pipeline := newPipeline("as-idle", s)
	selector := workerSelectorLabels(pipeline, s)
	for _, name := range []string{"p-a", "p-b", "p-c", "p-d"} {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "as-idle-" + name, Namespace: "default", Labels: selector},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "example/fetch"}}},
		}
		if err := k8sClient.Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
	}
	f := newScalerFixture(t)
	f.scaler.cooldown = 0
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: "as-idle", Stage: "fetch", Assigned: 2}}
	f.demand.active = map[string]int{"as-idle-p-a": 1, "as-idle-p-b": 1}

	f.scale(t)

	want := map[string]string{"as-idle-p-a": "1", "as-idle-p-b": "1", "as-idle-p-c": "0", "as-idle-p-d": "0"}
	for name, cost := range want {
		var pod corev1.Pod
		if err := k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: name}, &pod); err != nil {
			t.Fatal(err)
		}
		if got := pod.Annotations[podDeletionCost]; got != cost {
			t.Errorf("pod %s deletion cost = %q, want %q", name, got, cost)
		}
	}
	if got := replicasOf(t, "as-idle"); got != 2 {
		t.Fatalf("replicas = %d, want 2", got)
	}
}

func TestAutoscalerSuspendedPipelines(t *testing.T) {
	// create makes a suspended pipeline whose only stage is fetch (capacity 2) and waits for its Deployment.
	create := func(t *testing.T, name string, lo, hi int32) {
		t.Helper()
		p := newPipeline(name, workerStage("fetch", "example/fetch", lo, hi))
		p.Spec.Suspend = true
		if err := k8sClient.Create(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the worker Deployment", func() bool { _, ok := getWorkerDeployment(t, name, "fetch"); return ok })
	}
	demand := func(name string, queued, assigned int) []StageDemand {
		return []StageDemand{{Namespace: "default", Pipeline: name, Stage: "fetch", Queued: queued, Assigned: assigned}}
	}

	t.Run("keeps the pods of assigned tasks", func(t *testing.T) {
		create(t, "as-susp-keep", 2, 4)
		setReplicas(t, "as-susp-keep", 1)
		f := newScalerFixture(t)
		f.demand.demand = demand("as-susp-keep", 6, 1) // the queued tasks are held and need no pods
		f.scale(t)
		if got := replicasOf(t, "as-susp-keep"); got != 1 {
			t.Fatalf("replicas = %d, want 1: one task is still assigned", got)
		}
	})

	t.Run("scales to zero at once when nothing is assigned", func(t *testing.T) {
		create(t, "as-susp-idle", 2, 4)
		setReplicas(t, "as-susp-idle", 1)
		f := newScalerFixture(t) // the cooldown of a minute does not apply
		f.demand.demand = demand("as-susp-idle", 6, 0)
		f.scale(t)
		if got := replicasOf(t, "as-susp-idle"); got != 0 {
			t.Fatalf("replicas = %d, want 0", got)
		}
	})

	t.Run("overrides min", func(t *testing.T) {
		create(t, "as-susp-min", 2, 4)
		if got := replicasOf(t, "as-susp-min"); got != 2 {
			t.Fatalf("replicas = %d before the pass, want min 2", got)
		}
		f := newScalerFixture(t)
		f.scale(t)
		if got := replicasOf(t, "as-susp-min"); got != 0 {
			t.Fatalf("replicas = %d, want 0 despite min 2", got)
		}
	})

	t.Run("scales up at once after resuming", func(t *testing.T) {
		create(t, "as-susp-resume", 0, 10)
		f := newScalerFixture(t)
		f.demand.demand = demand("as-susp-resume", 10, 0)
		f.scale(t)
		if got := replicasOf(t, "as-susp-resume"); got != 0 {
			t.Fatalf("replicas = %d while suspended, want 0", got)
		}

		var p v1alpha1.Pipeline
		if err := k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "as-susp-resume"}, &p); err != nil {
			t.Fatal(err)
		}
		p.Spec.Suspend = false
		if err := k8sClient.Update(t.Context(), &p); err != nil {
			t.Fatal(err)
		}
		f.scale(t)
		if got := replicasOf(t, "as-susp-resume"); got != 5 {
			t.Fatalf("replicas = %d after resuming, want 5 (10 queued tasks at capacity 2)", got)
		}
	})
}

// jobStage is a Job-mode stage called convert, limited to maxParallel pods at a time.
func jobStage(maxParallel int32) v1alpha1.Stage {
	return v1alpha1.Stage{
		Name: "convert", Image: "example/convert", MaxParallel: ptr(maxParallel),
		Worker: &v1alpha1.StageWorker{Mode: v1alpha1.WorkerModeJob},
	}
}

// stageJobs lists the Jobs of the pipeline's convert stage.
func stageJobs(t *testing.T, pipeline string) []batchv1.Job {
	t.Helper()
	p := newPipeline(pipeline)
	var jobs batchv1.JobList
	err := k8sClient.List(t.Context(), &jobs, client.InNamespace("default"), client.MatchingLabels(workerSelectorLabels(p, v1alpha1.Stage{Name: "convert"})))
	if err != nil {
		t.Fatal(err)
	}
	return jobs.Items
}

func TestAutoscalerLaunchesOneJobPerTask(t *testing.T) {
	p := newPipeline("as-jobs", jobStage(5))
	createAcceptedPipeline(t, p)
	f := newScalerFixture(t)
	f.scaler.jobTTL = 90 * time.Second
	f.scaler.workers = testWorkerSettings()
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: p.Name, Stage: "convert", Queued: 3}}

	f.scale(t)
	f.scale(t) // a second pass finds the Jobs and creates no more

	jobs := stageJobs(t, p.Name)
	if len(jobs) != 3 {
		t.Fatalf("jobs = %d, want 3 (one per queued task)", len(jobs))
	}
	if len(workerDeployments(t, p.Name)) != 0 {
		t.Fatal("a Job-mode stage got a Deployment")
	}
	job := jobs[0]
	if owner := metav1.GetControllerOf(&job); owner == nil || owner.UID != getPipeline(t, p.Name).UID {
		t.Errorf("job owner = %+v, want the pipeline", owner)
	}
	if job.Labels[labelMode] != "Job" || job.Labels[labelStage] != "convert" || job.Labels[labelManagedBy] != managedByValue {
		t.Errorf("job labels = %v", job.Labels)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 || job.Spec.TTLSecondsAfterFinished == nil || *job.Spec.TTLSecondsAfterFinished != 90 {
		t.Errorf("backoffLimit %v, ttlSecondsAfterFinished %v; want 0 and 90", job.Spec.BackoffLimit, job.Spec.TTLSecondsAfterFinished)
	}
	pod := job.Spec.Template.Spec
	if pod.RestartPolicy != corev1.RestartPolicyNever || pod.Containers[0].Image != "example/convert" {
		t.Errorf("pod = restart %q image %q, want Never example/convert", pod.RestartPolicy, pod.Containers[0].Image)
	}
	if got, _ := envValue(pod.Containers[0].Env, "CELLO_WORKER_CAPACITY"); got != "1" {
		t.Errorf("CELLO_WORKER_CAPACITY = %q, want 1", got)
	}
	if got, _ := envValue(pod.Containers[0].Env, "CELLO_ORCHESTRATOR_URL"); got != "http://orchestrator.test:8080" {
		t.Errorf("CELLO_ORCHESTRATOR_URL = %q", got)
	}
	assertTokenVolume(t, pod)
}

func TestAutoscalerCapsJobsAtMaxParallelAndRefillsFinishedOnes(t *testing.T) {
	p := newPipeline("as-jobs-cap", jobStage(2))
	createAcceptedPipeline(t, p)
	f := newScalerFixture(t)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: p.Name, Stage: "convert", Queued: 5}}

	f.scale(t)
	f.scale(t)
	jobs := stageJobs(t, p.Name)
	if len(jobs) != 2 {
		t.Fatalf("jobs = %d, want 2 (maxParallel) after two passes", len(jobs))
	}

	// A finished Job no longer counts as active, so the next pass starts a replacement for the task that is still queued.
	done := jobs[0]
	now := metav1.Now()
	done.Status = batchv1.JobStatus{
		StartTime: &now, CompletionTime: &now, Succeeded: 1,
		Conditions: []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
		},
	}
	if err := k8sClient.Status().Update(t.Context(), &done); err != nil {
		t.Fatalf("mark the job complete: %v", err)
	}
	f.scale(t)
	if got := len(stageJobs(t, p.Name)); got != 3 {
		t.Fatalf("jobs = %d after one finished, want 3 (the finished one and two active)", got)
	}
}

func TestAutoscalerLaunchesNoJobsWhileSuspended(t *testing.T) {
	s := jobStage(2)
	p := newPipeline("as-jobs-susp", s)
	p.Spec.Suspend = true
	createAcceptedPipeline(t, p)
	f := newScalerFixture(t)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: p.Name, Stage: "convert", Queued: 4}}

	f.scale(t)

	if got := len(stageJobs(t, p.Name)); got != 0 {
		t.Fatalf("jobs = %d for a suspended pipeline, want 0", got)
	}
}

func TestAutoscalerDeletesIdleSurplusJobs(t *testing.T) {
	p := newPipeline("as-jobs-surplus", jobStage(3))
	createAcceptedPipeline(t, p)
	f := newScalerFixture(t)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: p.Name, Stage: "convert", Queued: 3}}
	f.scale(t)
	jobs := stageJobs(t, p.Name)
	if len(jobs) != 3 {
		t.Fatalf("jobs = %d, want 3", len(jobs))
	}
	// Every Job has a registered worker pod; the first one works on a task.
	active := map[string]int{}
	for i, job := range jobs {
		name := fmt.Sprintf("as-jobs-surplus-pod-%d", i)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Labels: map[string]string{"batch.kubernetes.io/job-name": job.Name}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: "example/convert"}}},
		}
		if err := k8sClient.Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
		active[name] = 0
	}
	active["as-jobs-surplus-pod-0"] = 1
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: p.Name, Stage: "convert", Assigned: 1}}
	f.demand.active = active

	f.scale(t)

	remaining := 0
	for _, job := range stageJobs(t, p.Name) {
		if job.DeletionTimestamp.IsZero() {
			remaining++
			if job.Name != jobs[0].Name {
				t.Errorf("job %s survived; only the busy job %s may", job.Name, jobs[0].Name)
			}
		}
	}
	if remaining != 1 {
		t.Fatalf("jobs left = %d, want 1 (the one working on a task)", remaining)
	}
}

func TestAutoscalerLeavesFinishingJobsAlone(t *testing.T) {
	p := newPipeline("as-jobs-finishing", jobStage(2))
	createAcceptedPipeline(t, p)
	f := newScalerFixture(t)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: p.Name, Stage: "convert", Queued: 2}}
	f.scale(t)

	// The tasks are done, but the Jobs have not completed yet: their workers are gone and the pods are exiting.
	f.demand.demand = nil
	f.scale(t)

	if got := len(stageJobs(t, p.Name)); got != 2 {
		t.Fatalf("jobs = %d, want 2: a Job that is finishing must not be deleted", got)
	}
}

func TestAutoscalerCountsJobsTheCacheDoesNotListYet(t *testing.T) {
	p := newPipeline("as-jobs-lag", jobStage(3))
	createAcceptedPipeline(t, p)
	f := newScalerFixture(t)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: p.Name, Stage: "convert", Queued: 3}}
	f.scale(t)

	// A cached client lags behind the writes of the previous pass: model it with a list that does not show the Jobs.
	f.scaler.client = hideJobs{Client: k8sClient}
	f.scale(t)

	f.scaler.client = k8sClient
	if got := len(stageJobs(t, p.Name)); got != 3 {
		t.Fatalf("jobs = %d, want 3: the Jobs of the first pass count although the list lagged", got)
	}
}

// hideJobs is a client whose lists of Jobs are empty.
type hideJobs struct{ client.Client }

func (h hideJobs) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*batchv1.JobList); ok {
		return nil
	}
	return h.Client.List(ctx, list, opts...)
}

func TestDesiredReplicas(t *testing.T) {
	stage := func(lo, hi, capacity int32) v1alpha1.Stage {
		return v1alpha1.Stage{Worker: &v1alpha1.StageWorker{Replicas: &v1alpha1.WorkerReplicas{Min: lo, Max: hi}, Capacity: &capacity}}
	}
	tests := []struct {
		name   string
		stage  v1alpha1.Stage
		demand StageDemand
		want   int32
	}{
		{"idle stays at min", stage(1, 5, 2), StageDemand{}, 1},
		{"idle scales to zero", stage(0, 5, 2), StageDemand{}, 0},
		{"rounds up", stage(0, 5, 2), StageDemand{Queued: 3}, 2},
		{"counts assigned tasks", stage(0, 5, 2), StageDemand{Queued: 1, Assigned: 4}, 3},
		{"capped by max", stage(0, 5, 1), StageDemand{Queued: 50}, 5},
		{"raised to min", stage(3, 5, 4), StageDemand{Queued: 1}, 3},
		{"maxParallel caps the demand", func() v1alpha1.Stage {
			st := stage(0, 10, 2)
			st.MaxParallel = ptr(int32(6))
			return st
		}(), StageDemand{Queued: 50}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := desiredReplicas(tt.stage, tt.demand); got != tt.want {
				t.Fatalf("desiredReplicas = %d, want %d", got, tt.want)
			}
		})
	}
}
