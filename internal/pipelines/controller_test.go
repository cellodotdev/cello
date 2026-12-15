package pipelines

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// fakeRecorder is an in-memory Recorder keyed by "namespace/name".
type fakeRecorder struct {
	mu      sync.Mutex
	records map[string]Pipeline
}

func (f *fakeRecorder) Upsert(_ context.Context, p Pipeline) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records[p.Namespace+"/"+p.Name] = p
	return nil
}

func (f *fakeRecorder) Delete(_ context.Context, namespace, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.records, namespace+"/"+name)
	return nil
}

func (f *fakeRecorder) get(namespace, name string) (Pipeline, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.records[namespace+"/"+name]
	return p, ok
}

var (
	k8sClient  client.Client
	restConfig *rest.Config
	recorder   = &fakeRecorder{records: map[string]Pipeline{}}

	reconcilerRegistry = prometheus.NewRegistry()
	reconcilerMetrics  = NewMetrics(reconcilerRegistry)
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Println("skipping: KUBEBUILDER_ASSETS unset; run make test")
		os.Exit(0)
	}
	os.Exit(run(m))
}

func run(m *testing.M) int {
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../deploy/k8s/crds"},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "envtest start:", err)
		return 1
	}
	restConfig = cfg
	defer func() { _ = env.Stop() }()

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	// One manager for the whole package: controller names must be unique per process.
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "new manager:", err)
		return 1
	}
	if err := NewReconciler(mgr.GetClient(), recorder, reconcilerMetrics, testWorkerSettings()).SetupWithManager(mgr); err != nil {
		fmt.Fprintln(os.Stderr, "setup controller:", err)
		return 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		if err := mgr.Start(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "manager:", err)
		}
	}()

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		return 1
	}
	code := m.Run()
	cancel()
	return code
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out after 10s waiting for %s", what)
}

func newPipeline(name string, stages ...v1alpha1.Stage) *v1alpha1.Pipeline {
	return &v1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec:       v1alpha1.PipelineSpec{Stages: stages},
	}
}

func TestControllerRecordsAndDeletes(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("two-stage",
		v1alpha1.Stage{Name: "extract", Image: "example/extract"},
		v1alpha1.Stage{Name: "enrich", Image: "example/enrich"},
	)
	if err := k8sClient.Create(ctx, p); err != nil {
		t.Fatal(err)
	}

	key := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
	eventually(t, "Accepted=True", func() bool {
		var got v1alpha1.Pipeline
		if err := k8sClient.Get(ctx, key, &got); err != nil {
			return false
		}
		return meta.IsStatusConditionTrue(got.Status.Conditions, "Accepted") && got.Status.ObservedGeneration == 1
	})
	eventually(t, "record with generation 1", func() bool {
		rec, ok := recorder.get(p.Namespace, p.Name)
		return ok && rec.Generation == 1
	})
	if rec, _ := recorder.get(p.Namespace, p.Name); rec.Acceptance.Status != "True" || rec.Acceptance.Reason != "Recorded" {
		t.Errorf("recorded acceptance = %+v, want True/Recorded", rec.Acceptance)
	}
	if got := testutil.ToFloat64(reconcilerMetrics.accepted.WithLabelValues(p.Namespace, p.Name)); got != 1 {
		t.Errorf("cello_pipeline_accepted = %v, want 1", got)
	}

	if err := k8sClient.Delete(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "record removal", func() bool {
		_, ok := recorder.get(p.Namespace, p.Name)
		return !ok
	})
	// Not WithLabelValues: that would create the series it looks for.
	eventually(t, "cello_pipeline_accepted removal", func() bool { return !hasAcceptedSeries(t, p.Namespace, p.Name) })
}

// hasAcceptedSeries reports whether cello_pipeline_accepted has a sample for the pipeline.
func hasAcceptedSeries(t *testing.T, namespace, name string) bool {
	t.Helper()
	families, err := reconcilerRegistry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "cello_pipeline_accepted" {
			continue
		}
		for _, metric := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range metric.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["namespace"] == namespace && labels["pipeline"] == name {
				return true
			}
		}
	}
	return false
}

func TestCRDRejectsEmptyStages(t *testing.T) {
	err := k8sClient.Create(t.Context(), newPipeline("no-stages"))
	if !apierrors.IsInvalid(err) {
		t.Fatalf("Create with no stages: err = %v, want Invalid", err)
	}
}

func TestCRDRejectsBadStageName(t *testing.T) {
	err := k8sClient.Create(t.Context(), newPipeline("bad-name", v1alpha1.Stage{Name: "Bad_Name", Image: "example/x"}))
	if !apierrors.IsInvalid(err) {
		t.Fatalf("Create with bad stage name: err = %v, want Invalid", err)
	}
}

func reconcileOutcome(t *testing.T, p *v1alpha1.Pipeline) (v1alpha1.Pipeline, Pipeline) {
	t.Helper()
	ctx := t.Context()
	if err := k8sClient.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	key := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
	var got v1alpha1.Pipeline
	eventually(t, "Accepted condition", func() bool {
		return k8sClient.Get(ctx, key, &got) == nil && meta.FindStatusCondition(got.Status.Conditions, "Accepted") != nil
	})
	rec, ok := recorder.get(p.Namespace, p.Name)
	if !ok {
		t.Fatal("pipeline not recorded")
	}
	return got, rec
}

func TestControllerRecordsSchedule(t *testing.T) {
	p := newPipeline("scheduled", v1alpha1.Stage{Name: "fetch", Image: "example/fetch"})
	p.Spec.Schedule = "*/3 * * * *"
	got, rec := reconcileOutcome(t, p)

	if !meta.IsStatusConditionTrue(got.Status.Conditions, "Accepted") {
		t.Fatalf("conditions = %v, want Accepted=True", got.Status.Conditions)
	}
	if rec.NextRunAt == nil {
		t.Fatal("NextRunAt is nil, want the next cron tick")
	}
	if got.Spec.ConcurrencyPolicy != v1alpha1.ForbidConcurrent {
		t.Fatalf("ConcurrencyPolicy = %q, want the Forbid default", got.Spec.ConcurrencyPolicy)
	}
}

func TestControllerRejectsInvalidSchedule(t *testing.T) {
	p := newPipeline("bad-schedule", v1alpha1.Stage{Name: "fetch", Image: "example/fetch"})
	p.Spec.Schedule = "not a cron"
	got, rec := reconcileOutcome(t, p)

	cond := meta.FindStatusCondition(got.Status.Conditions, "Accepted")
	if cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidSchedule" {
		t.Fatalf("condition = %+v, want Accepted=False InvalidSchedule", cond)
	}
	if rec.NextRunAt != nil {
		t.Fatalf("NextRunAt = %v, want nil", rec.NextRunAt)
	}
	if rec.Acceptance.Status != "False" || rec.Acceptance.Reason != "InvalidSchedule" || rec.Acceptance.Message != cond.Message {
		t.Fatalf("recorded acceptance = %+v, want False/InvalidSchedule with the condition's message", rec.Acceptance)
	}
	if got := testutil.ToFloat64(reconcilerMetrics.accepted.WithLabelValues(p.Namespace, p.Name)); got != 0 {
		t.Fatalf("cello_pipeline_accepted = %v, want 0", got)
	}
}

func TestControllerSuspendsAndResumes(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("suspendable", v1alpha1.Stage{Name: "fetch", Image: "example/fetch"})
	p.Spec.Schedule = "*/3 * * * *"
	p.Spec.Suspend = true
	got, rec := reconcileOutcome(t, p)

	cond := meta.FindStatusCondition(got.Status.Conditions, "Suspended")
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "Suspended" || cond.Message != "pipeline is suspended: no run starts" {
		t.Fatalf("Suspended condition = %+v, want True with reason Suspended", cond)
	}
	if !meta.IsStatusConditionTrue(got.Status.Conditions, "Accepted") {
		t.Fatalf("conditions = %v, want Accepted=True for a valid schedule", got.Status.Conditions)
	}
	if rec.NextRunAt != nil {
		t.Fatalf("NextRunAt = %v while suspended, want nil", rec.NextRunAt)
	}

	key := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
	if err := k8sClient.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	p.Spec.Suspend = false
	if err := k8sClient.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "Suspended=False and a pending tick", func() bool {
		var now v1alpha1.Pipeline
		if err := k8sClient.Get(ctx, key, &now); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(now.Status.Conditions, "Suspended")
		rec, ok := recorder.get(p.Namespace, p.Name)
		return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "NotSuspended" &&
			now.Status.ObservedGeneration == 2 && ok && rec.NextRunAt != nil && rec.NextRunAt.After(time.Now())
	})
}

func TestPrintColumnShowsSuspended(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("suspended-column", v1alpha1.Stage{Name: "fetch", Image: "example/fetch"})
	p.Spec.Suspend = true
	if err := k8sClient.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := clientset.CoreV1().RESTClient().Get().
		AbsPath("/apis/cello.dev/v1alpha1/namespaces/default/pipelines/suspended-column").
		SetHeader("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io").
		DoRaw(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var table metav1.Table
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatalf("decode table: %v\n%s", err, raw)
	}
	column := -1
	for i, def := range table.ColumnDefinitions {
		if def.Name == "Suspended" {
			column = i
		}
	}
	if column < 0 || len(table.Rows) != 1 || table.Rows[0].Cells[column] != true {
		t.Fatalf("table = %+v, want a Suspended column with true in the row", table)
	}
}

func TestCRDRejectsFanOutOnFirstStage(t *testing.T) {
	p := newPipeline("first-fan-out", v1alpha1.Stage{Name: "fetch", Image: "example/fetch", FanOut: v1alpha1.FanOutPerAvailableWorker})
	if err := k8sClient.Create(t.Context(), p); !apierrors.IsInvalid(err) {
		t.Fatalf("Create with fanOut on first stage: err = %v, want Invalid", err)
	}
}

func TestCRDRejectsUnknownConcurrencyPolicy(t *testing.T) {
	p := newPipeline("replace-policy", v1alpha1.Stage{Name: "fetch", Image: "example/fetch"})
	p.Spec.ConcurrencyPolicy = "Replace"
	if err := k8sClient.Create(t.Context(), p); !apierrors.IsInvalid(err) {
		t.Fatalf("Create with concurrencyPolicy Replace: err = %v, want Invalid", err)
	}
}

// workerStage returns a stage with a managed Deployment of min to max replicas.
func workerStage(name, image string, lo, hi int32) v1alpha1.Stage {
	return v1alpha1.Stage{
		Name: name, Image: image, Command: []string{"/worker", name},
		Worker: &v1alpha1.StageWorker{Replicas: &v1alpha1.WorkerReplicas{Min: lo, Max: hi}, Capacity: ptr(int32(2))},
	}
}

// workerDeployments lists the managed Deployments of the pipeline.
func workerDeployments(t *testing.T, pipeline string) []appsv1.Deployment {
	t.Helper()
	var list appsv1.DeploymentList
	selector := labels.SelectorFromSet(labels.Set{labelManagedBy: managedByValue, labelPipeline: pipeline})
	if err := k8sClient.List(t.Context(), &list, client.InNamespace("default"), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

func getWorkerDeployment(t *testing.T, pipeline, stage string) (appsv1.Deployment, bool) {
	t.Helper()
	var d appsv1.Deployment
	err := k8sClient.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: workerResourceName(pipeline, stage)}, &d)
	return d, err == nil
}

func envValue(env []corev1.EnvVar, name string) (string, bool) {
	for _, e := range slices.Backward(env) {
		if e.Name == name {
			return e.Value, true
		}
	}
	return "", false
}

func testWorkerSettings() WorkerSettings {
	return WorkerSettings{OrchestratorURL: "http://orchestrator.test:8080", TokenAudience: "cello-test"}
}

// assertTokenVolume requires the pod to get the projected ServiceAccount token of ADR-0014 and the worker's
// container to read it: the mount path wins over a CELLO_TOKEN_FILE of worker.env.
func assertTokenVolume(t *testing.T, pod corev1.PodSpec) {
	t.Helper()
	if len(pod.Volumes) != 2 || pod.Volumes[0].Name != "cello-token" || pod.Volumes[0].Projected == nil || len(pod.Volumes[0].Projected.Sources) != 1 {
		t.Fatalf("volumes = %+v, want the projected volume cello-token, then tmp", pod.Volumes)
	}
	if pod.Volumes[1].Name != "tmp" || pod.Volumes[1].EmptyDir == nil {
		t.Fatalf("volume %+v, want the emptyDir tmp", pod.Volumes[1])
	}
	token := pod.Volumes[0].Projected.Sources[0].ServiceAccountToken
	if token == nil || token.Audience != "cello-test" || token.ExpirationSeconds == nil || *token.ExpirationSeconds != 3600 || token.Path != "token" {
		t.Fatalf("projected source = %+v, want audience cello-test, 3600 seconds, path token", token)
	}
	c := pod.Containers[0]
	if len(c.VolumeMounts) != 2 || c.VolumeMounts[0].Name != "cello-token" || c.VolumeMounts[0].MountPath != "/var/run/secrets/cello.dev/serviceaccount" || !c.VolumeMounts[0].ReadOnly {
		t.Fatalf("volume mounts = %+v, want cello-token read-only at /var/run/secrets/cello.dev/serviceaccount, then tmp", c.VolumeMounts)
	}
	if c.VolumeMounts[1].Name != "tmp" || c.VolumeMounts[1].MountPath != "/tmp" {
		t.Fatalf("volume mount %+v, want tmp at /tmp", c.VolumeMounts[1])
	}
	if got, _ := envValue(c.Env, "CELLO_TOKEN_FILE"); got != "/var/run/secrets/cello.dev/serviceaccount/token" {
		t.Errorf("CELLO_TOKEN_FILE = %q, want the mounted token file", got)
	}
}

func TestControllerCreatesWorkerDeployment(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("wd-create", workerStage("fetch", "example/fetch:1", 2, 5), v1alpha1.Stage{Name: "plain", Image: "example/plain"})
	p.Spec.Stages[0].Worker.Env = []corev1.EnvVar{{Name: "CELLO_TASK_NAME", Value: "overridden"}, {Name: "KEEP", Value: "me"}, {Name: "CELLO_TOKEN_FILE", Value: "x"}}
	if err := k8sClient.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the worker Deployment", func() bool { return len(workerDeployments(t, p.Name)) == 1 })
	if got := workerDeployments(t, p.Name); len(got) != 1 {
		t.Fatalf("deployments = %d, want 1 (the plain stage has no worker)", len(got))
	}

	d, _ := getWorkerDeployment(t, p.Name, "fetch")
	if want := workerResourceName(p.Name, "fetch"); d.Name != want {
		t.Fatalf("name = %q, want %q", d.Name, want)
	}
	owner := metav1.GetControllerOf(&d)
	if owner == nil || owner.UID != p.UID || owner.Kind != "Pipeline" || owner.BlockOwnerDeletion == nil || !*owner.BlockOwnerDeletion {
		t.Fatalf("controller owner = %+v, want the pipeline %s with blockOwnerDeletion", owner, p.UID)
	}
	if d.Spec.Replicas == nil || *d.Spec.Replicas != 2 {
		t.Fatalf("replicas = %v, want min 2", d.Spec.Replicas)
	}
	c := d.Spec.Template.Spec.Containers[0]
	if c.Name != "worker" || c.Image != "example/fetch:1" || !slices.Equal(c.Command, []string{"/worker", "fetch"}) {
		t.Fatalf("container = %q %q %v, want worker example/fetch:1 [/worker fetch]", c.Name, c.Image, c.Command)
	}
	for name, want := range map[string]string{
		"CELLO_ORCHESTRATOR_URL": "http://orchestrator.test:8080",
		"CELLO_WORKER_CAPACITY":  "2",
		"CELLO_TASK_NAME":        "fetch",
		"CELLO_WORKER_NAMESPACE": "default",
		"CELLO_WORKER_PIPELINE":  "wd-create",
		"KEEP":                   "me",
	} {
		if got, ok := envValue(c.Env, name); !ok || got != want {
			t.Errorf("env %s = %q (set %v), want %q", name, got, ok, want)
		}
	}
	assertTokenVolume(t, d.Spec.Template.Spec)
	if sc := d.Spec.Template.Spec.SecurityContext; sc == nil || sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot {
		t.Errorf("pod security context = %+v, want runAsNonRoot", sc)
	}
	if sc := c.SecurityContext; sc == nil || sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem {
		t.Errorf("container security context = %+v, want readOnlyRootFilesystem", sc)
	}
	// The hash is of the template as rendered, not as the API server defaulted it.
	rendered, err := workerPodTemplate(p, p.Spec.Stages[0], testWorkerSettings())
	if err != nil {
		t.Fatal(err)
	}
	if got := d.Annotations[annotationTemplateHash]; got == "" || got != templateHash(rendered) {
		t.Errorf("template hash annotation = %q, want %q", got, templateHash(rendered))
	}
	for k, v := range workerSelectorLabels(p, p.Spec.Stages[0]) {
		if d.Spec.Selector.MatchLabels[k] != v || d.Spec.Template.Labels[k] != v {
			t.Errorf("label %s: selector %q, pod %q, want %q", k, d.Spec.Selector.MatchLabels[k], d.Spec.Template.Labels[k], v)
		}
	}
}

func TestControllerRollsWorkerDeploymentOnImageChange(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("wd-roll", workerStage("fetch", "example/fetch:1", 1, 9))
	if err := k8sClient.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the worker Deployment", func() bool { _, ok := getWorkerDeployment(t, p.Name, "fetch"); return ok })
	before, _ := getWorkerDeployment(t, p.Name, "fetch")

	// The autoscaler owns spec.replicas; a rollout must not undo its choice.
	patch := client.MergeFrom(before.DeepCopy())
	before.Spec.Replicas = ptr(int32(7))
	if err := k8sClient.Patch(ctx, &before, patch); err != nil {
		t.Fatal(err)
	}

	key := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
	if err := k8sClient.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	p.Spec.Stages[0].Image = "example/fetch:2"
	if err := k8sClient.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the new image", func() bool {
		d, _ := getWorkerDeployment(t, p.Name, "fetch")
		return d.Spec.Template.Spec.Containers[0].Image == "example/fetch:2"
	})
	after, _ := getWorkerDeployment(t, p.Name, "fetch")
	if after.Annotations[annotationTemplateHash] == before.Annotations[annotationTemplateHash] {
		t.Errorf("template hash unchanged after the image change: %s", after.Annotations[annotationTemplateHash])
	}
	if after.Spec.Replicas == nil || *after.Spec.Replicas != 7 {
		t.Errorf("replicas = %v after the rollout, want the autoscaler's 7", after.Spec.Replicas)
	}
}

func TestControllerDeletesRemovedWorkerStage(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("wd-remove", workerStage("fetch", "example/fetch", 1, 2), workerStage("load", "example/load", 1, 2))
	if err := k8sClient.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "two Deployments", func() bool { return len(workerDeployments(t, p.Name)) == 2 })

	// The token lives in the pod template only: the volume is projected by the kubelet, no Secret is created.
	load, _ := getWorkerDeployment(t, p.Name, "load")
	assertTokenVolume(t, load.Spec.Template.Spec)

	key := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
	if err := k8sClient.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	p.Spec.Stages = p.Spec.Stages[:1]
	if err := k8sClient.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the removed stage's Deployment to go", func() bool {
		_, ok := getWorkerDeployment(t, p.Name, "load")
		return !ok
	})
	if _, ok := getWorkerDeployment(t, p.Name, "fetch"); !ok {
		t.Error("the Deployment of the remaining stage was deleted")
	}
	var secrets corev1.SecretList
	if err := k8sClient.List(ctx, &secrets, client.InNamespace(p.Namespace), client.MatchingLabels{labelManagedBy: managedByValue}); err != nil {
		t.Fatal(err)
	}
	if len(secrets.Items) != 0 {
		t.Errorf("managed Secrets = %d, want none: worker credentials are projected tokens", len(secrets.Items))
	}
}

func TestControllerRecreatesDeletedWorkerDeployment(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("wd-recreate", workerStage("fetch", "example/fetch", 1, 2))
	if err := k8sClient.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the worker Deployment", func() bool { _, ok := getWorkerDeployment(t, p.Name, "fetch"); return ok })
	first, _ := getWorkerDeployment(t, p.Name, "fetch")
	if err := k8sClient.Delete(ctx, &first); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a new Deployment", func() bool {
		d, ok := getWorkerDeployment(t, p.Name, "fetch")
		return ok && d.UID != first.UID
	})
}

func TestControllerSkipsForeignDeployment(t *testing.T) {
	ctx := t.Context()
	pods := map[string]string{"app": "foreign"}
	foreign := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: workerResourceName("wd-foreign", "fetch"), Namespace: "default"},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr(int32(0)),
			Selector: &metav1.LabelSelector{MatchLabels: pods},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: pods},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "x", Image: "foreign:1"}}},
			},
		},
	}
	if err := k8sClient.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	p := newPipeline("wd-foreign", workerStage("fetch", "example/fetch", 1, 2), workerStage("load", "example/load", 1, 2))
	if err := k8sClient.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the other stage's Deployment", func() bool { _, ok := getWorkerDeployment(t, p.Name, "load"); return ok })

	got, _ := getWorkerDeployment(t, p.Name, "fetch")
	if got.UID != foreign.UID || len(got.OwnerReferences) != 0 || got.Spec.Template.Spec.Containers[0].Image != "foreign:1" {
		t.Errorf("foreign Deployment changed: owners %v, image %q", got.OwnerReferences, got.Spec.Template.Spec.Containers[0].Image)
	}
}

func TestControllerSetsGraceAndDrainFromTimeout(t *testing.T) {
	tests := []struct {
		name      string
		timeout   v1alpha1.Duration
		grace     *int64
		wantGrace int64
		wantDrain string
	}{
		{"timeout raises the default", "120s", nil, 135, "125"},
		{"a declared grace above the timeout wins", "60s", ptr(int64(300)), 300, "290"},
		{"no timeout keeps 30 seconds", "", nil, 30, "20"},
		{"a short grace leaves the SDK one second", "", ptr(int64(5)), 5, "1"},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := workerStage("fetch", "example/fetch", 1, 2)
			s.Timeout = tt.timeout
			s.Worker.TerminationGracePeriodSeconds = tt.grace
			p := newPipeline(fmt.Sprintf("wd-grace-%d", i), s)
			if err := k8sClient.Create(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the worker Deployment", func() bool { _, ok := getWorkerDeployment(t, p.Name, "fetch"); return ok })
			d, _ := getWorkerDeployment(t, p.Name, "fetch")
			spec := d.Spec.Template.Spec
			if spec.TerminationGracePeriodSeconds == nil || *spec.TerminationGracePeriodSeconds != tt.wantGrace {
				t.Errorf("terminationGracePeriodSeconds = %v, want %d", spec.TerminationGracePeriodSeconds, tt.wantGrace)
			}
			if got, _ := envValue(spec.Containers[0].Env, "CELLO_WORKER_DRAIN_TIMEOUT_SECONDS"); got != tt.wantDrain {
				t.Errorf("CELLO_WORKER_DRAIN_TIMEOUT_SECONDS = %q, want %q", got, tt.wantDrain)
			}
		})
	}
}

func TestControllerSetsRollingUpdateStrategy(t *testing.T) {
	p := newPipeline("wd-strategy", workerStage("fetch", "example/fetch", 1, 2))
	if err := k8sClient.Create(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the worker Deployment", func() bool { _, ok := getWorkerDeployment(t, p.Name, "fetch"); return ok })
	d, _ := getWorkerDeployment(t, p.Name, "fetch")
	ru := d.Spec.Strategy.RollingUpdate
	if d.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType || ru == nil ||
		ru.MaxSurge.String() != "25%" || ru.MaxUnavailable.String() != "0" {
		t.Fatalf("strategy = %+v, want RollingUpdate with maxSurge 25%% and maxUnavailable 0", d.Spec.Strategy)
	}
}

func TestControllerSwitchesStageBetweenDeploymentAndJobMode(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("wd-switch", workerStage("convert", "example/convert", 1, 2))
	createAcceptedPipeline(t, p)
	if _, ok := getWorkerDeployment(t, p.Name, "convert"); !ok {
		t.Fatal("no Deployment in Deployment mode")
	}

	key := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
	if err := k8sClient.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	p.Spec.Stages[0] = jobStage(2)
	if err := k8sClient.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the Deployment of the stage that became a Job stage to go", func() bool {
		_, ok := getWorkerDeployment(t, p.Name, "convert")
		return !ok
	})

	// The autoscaler starts a Job; switching back removes it with the stage's Job mode.
	f := newScalerFixture(t)
	f.demand.demand = []StageDemand{{Namespace: "default", Pipeline: p.Name, Stage: "convert", Queued: 1}}
	f.scale(t)
	if got := len(stageJobs(t, p.Name)); got != 1 {
		t.Fatalf("jobs = %d, want 1", got)
	}
	if err := k8sClient.Get(ctx, key, p); err != nil {
		t.Fatal(err)
	}
	p.Spec.Stages[0] = workerStage("convert", "example/convert", 1, 2)
	if err := k8sClient.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the Job of the stage that became a Deployment stage to go", func() bool {
		for _, job := range stageJobs(t, p.Name) {
			if job.DeletionTimestamp.IsZero() {
				return false
			}
		}
		return true
	})
}
