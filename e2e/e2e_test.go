//go:build e2e

// Package e2e holds the end-to-end tests of the orchestrator and its managed workers. They run on a throwaway kind
// cluster that make test-e2e builds, which also builds and loads the e2e worker image.
package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

var (
	k8s     client.Client
	baseURL string
	imageA  string
	imageB  string
	// apiToken authenticates the tests' requests to the orchestrator as the cluster-wide ServiceAccount cello-dev/developer (ADR-0014); the pipelines of the tests live in random e2e-* namespaces.
	apiToken string
	kube     kubernetes.Interface
	// restCfg is the connection of kube and k8s, for the port-forwards of the cluster tests.
	restCfg *rest.Config
)

func TestMain(m *testing.M) {
	baseURL, imageA, imageB = os.Getenv("CELLO_E2E_URL"), os.Getenv("CELLO_E2E_IMAGE_A"), os.Getenv("CELLO_E2E_IMAGE_B")
	kubeContext := os.Getenv("CELLO_E2E_KUBE_CONTEXT")
	if baseURL == "" || imageA == "" || imageB == "" || kubeContext == "" {
		fmt.Fprintln(os.Stderr, "e2e: CELLO_E2E_URL, CELLO_E2E_KUBE_CONTEXT, CELLO_E2E_IMAGE_A and CELLO_E2E_IMAGE_B are required; run make test-e2e")
		os.Exit(2)
	}
	cfg, err := config.GetConfigWithContext(kubeContext)
	restCfg = cfg
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e: kube config:", err)
		os.Exit(2)
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, v1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			fmt.Fprintln(os.Stderr, "e2e: scheme:", err)
			os.Exit(2)
		}
	}
	if k8s, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		fmt.Fprintln(os.Stderr, "e2e: client:", err)
		os.Exit(2)
	}
	if kube, err = kubernetes.NewForConfig(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "e2e: token:", err)
		os.Exit(2)
	}
	tokenRequest := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{"cello"}, ExpirationSeconds: ptr(int64(3600))}}
	resp, err := kube.CoreV1().ServiceAccounts("cello-dev").CreateToken(context.Background(), "developer", tokenRequest, metav1.CreateOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e: token:", err)
		os.Exit(2)
	}
	apiToken = resp.Status.Token
	os.Exit(m.Run())
}

// newNamespace creates a namespace for one test and deletes it when the test ends.
func newNamespace(t *testing.T) string {
	t.Helper()
	suffix := make([]byte, 4)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "e2e-" + hex.EncodeToString(suffix)}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), ns) })
	return ns.Name
}

func ptr[T any](v T) *T { return &v }

// createPipeline creates a pipeline of the stages in the namespace.
func createPipeline(t *testing.T, ns, name string, stages ...v1alpha1.Stage) *v1alpha1.Pipeline {
	t.Helper()
	p := &v1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       v1alpha1.PipelineSpec{Stages: stages},
	}
	if err := k8s.Create(t.Context(), p); err != nil {
		t.Fatalf("create pipeline: %v", err)
	}
	return p
}

// workerStage is a stage the orchestrator runs workers for, on e2e worker image A.
func workerStage(name string, w v1alpha1.StageWorker) v1alpha1.Stage {
	return v1alpha1.Stage{Name: name, Image: imageA, Worker: &w}
}

func replicas(lo, hi int32) *v1alpha1.WorkerReplicas {
	return &v1alpha1.WorkerReplicas{Min: lo, Max: hi}
}

// fetchJSON decodes the orchestrator's response to GET path into out. A transport failure or a status other than 200 is an
// error, which carries the status.
func fetchJSON(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+apiToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("GET %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: status %d", path, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("GET %s: decode: %w", path, err)
	}
	return nil
}

// getJSON decodes the orchestrator's response to GET path into out.
func getJSON(t *testing.T, path string, out any) {
	t.Helper()
	if err := fetchJSON(t.Context(), path, out); err != nil {
		t.Fatal(err)
	}
}

type runID string

// trigger starts a run of the pipeline with input and returns its id.
func trigger(t *testing.T, ns, name string, input any) runID {
	t.Helper()
	body, err := json.Marshal(map[string]any{"input": input})
	if err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("/v1/pipelines/%s/%s/runs", ns, name)
	var id runID
	eventually(t, "the pipeline to be accepted by the orchestrator", time.Minute, func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+apiToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
			return false // the controller has not recorded the pipeline yet
		}
		var run struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&run); err != nil || run.ID == "" {
			t.Fatalf("POST %s: decode: %v", path, err)
		}
		id = runID(run.ID)
		return true
	})
	return id
}

type taskCounts struct {
	Queued, Assigned, Succeeded, Failed, Cancelled int
}

type runDetail struct {
	State      string `json:"state"`
	Error      string `json:"error"`
	StageIndex int    `json:"stageIndex"`
	Stages     []struct {
		Name  string     `json:"name"`
		Total int        `json:"total"`
		Tasks taskCounts `json:"tasks"`
	} `json:"stages"`
}

func getRun(t *testing.T, id runID) runDetail {
	t.Helper()
	var run runDetail
	getJSON(t, "/v1/runs/"+string(id), &run)
	return run
}

// waitRun waits until the run is in state. A run that finishes in another state fails the test at once. Requests that
// fail (an orchestrator replica restarting) are retried.
func waitRun(t *testing.T, id runID, state string, timeout time.Duration) runDetail {
	t.Helper()
	var run runDetail
	eventually(t, fmt.Sprintf("run %s to be %s", id, state), timeout, func() bool {
		var got runDetail
		if err := fetchJSON(t.Context(), "/v1/runs/"+string(id), &got); err != nil {
			return false
		}
		run = got
		if run.State != state && run.State != "running" {
			t.Fatalf("run %s ended %s (%s), want %s", id, run.State, run.Error, state)
		}
		return run.State == state
	})
	return run
}

type runTask struct {
	ID      string `json:"id"`
	State   string `json:"state"`
	Attempt int    `json:"attempt"`
}

// runTasks returns the tasks of one stage of the run.
func runTasks(t *testing.T, id runID, stage int) []runTask {
	t.Helper()
	var out struct {
		Tasks []runTask `json:"tasks"`
	}
	q := url.Values{"stageIndex": {fmt.Sprint(stage)}, "limit": {"500"}}
	getJSON(t, fmt.Sprintf("/v1/runs/%s/tasks?%s", id, q.Encode()), &out)
	return out.Tasks
}

// requireTasks fails the test unless every stage of the run has all its tasks, each in state. It returns the tasks per stage.
func requireTasks(t *testing.T, id runID, run runDetail, state string) [][]runTask {
	t.Helper()
	stages := make([][]runTask, len(run.Stages))
	for i, stage := range run.Stages {
		stages[i] = runTasks(t, id, i)
		if len(stages[i]) != stage.Total {
			t.Errorf("stage %d (%s) has %d tasks, want %d", i, stage.Name, len(stages[i]), stage.Total)
		}
		for _, task := range stages[i] {
			if task.State != state {
				t.Errorf("stage %d (%s): task %s is %s, want %s", i, stage.Name, task.ID, task.State, state)
			}
		}
	}
	return stages
}

type runEvent struct {
	Seq    int64          `json:"seq"`
	Type   string         `json:"type"`
	Detail map[string]any `json:"detail"`
}

// runEvents returns every event of the run in seq order.
func runEvents(t *testing.T, id runID) []runEvent {
	t.Helper()
	var all []runEvent
	after := int64(0)
	for {
		var page struct {
			Events    []runEvent `json:"events"`
			NextAfter *int64     `json:"nextAfter"`
		}
		getJSON(t, fmt.Sprintf("/v1/runs/%s/events?after=%d&limit=500", id, after), &page)
		all = append(all, page.Events...)
		if page.NextAfter == nil {
			return all
		}
		after = *page.NextAfter
	}
}

// podsOf lists the pods of the Deployment.
func podsOf(t *testing.T, ns, deployment string) []corev1.Pod {
	t.Helper()
	var d appsv1.Deployment
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: deployment}, &d); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	sel := labels.SelectorFromSet(d.Spec.Selector.MatchLabels)
	if err := k8s.List(t.Context(), &pods, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		t.Fatal(err)
	}
	return pods.Items
}

// eventually polls cond every 500 ms until it holds or the timeout passes.
func eventually(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// managedDeployments lists the Deployments the orchestrator created in the namespace.
func managedDeployments(t *testing.T, ns string) []appsv1.Deployment {
	t.Helper()
	var list appsv1.DeploymentList
	sel := labels.SelectorFromSet(labels.Set{"app.kubernetes.io/part-of": "cello"})
	if err := k8s.List(t.Context(), &list, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

// setStageImage changes the image of one stage of the pipeline.
func setStageImage(t *testing.T, p *v1alpha1.Pipeline, stage, image string) {
	t.Helper()
	key := client.ObjectKeyFromObject(p)
	for range 5 {
		if err := k8s.Get(t.Context(), key, p); err != nil {
			t.Fatal(err)
		}
		for i := range p.Spec.Stages {
			if p.Spec.Stages[i].Name == stage {
				p.Spec.Stages[i].Image = image
			}
		}
		if err := k8s.Update(t.Context(), p); err == nil {
			return
		}
	}
	t.Fatalf("update pipeline %s: conflicts", key)
}

func TestManagedDeployments(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem,
		Worker: &v1alpha1.StageWorker{Replicas: replicas(1, 2), Capacity: ptr(int32(2))}}
	p := createPipeline(t, ns, "mw", workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}), work)

	eventually(t, "two managed Deployments", time.Minute, func() bool { return len(managedDeployments(t, ns)) == 2 })
	if got := len(managedDeployments(t, ns)); got != 2 {
		t.Fatalf("managed deployments = %d, want 2", got)
	}

	items := make([]map[string]int, 10)
	for i := range items {
		items[i] = map[string]int{"ms": 100}
	}
	mwID := trigger(t, ns, "mw", map[string]any{"items": items})
	requireTasks(t, mwID, waitRun(t, mwID, "succeeded", 5*time.Minute), "succeeded")

	setStageImage(t, p, "work", imageB)
	key := client.ObjectKey{Namespace: ns, Name: "mw-work"}
	eventually(t, "the rollout of image B", 2*time.Minute, func() bool {
		var d appsv1.Deployment
		if err := k8s.Get(t.Context(), key, &d); err != nil {
			return false
		}
		// The status counts are stale until the Deployment controller observed the new generation.
		if d.Spec.Template.Spec.Containers[0].Image != imageB || d.Status.ObservedGeneration < d.Generation ||
			d.Status.UpdatedReplicas != d.Status.Replicas || d.Status.AvailableReplicas != d.Status.Replicas {
			return false
		}
		var sets appsv1.ReplicaSetList
		sel := labels.SelectorFromSet(d.Spec.Selector.MatchLabels)
		if err := k8s.List(t.Context(), &sets, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
			return false
		}
		for _, rs := range sets.Items {
			if rs.Spec.Template.Spec.Containers[0].Image == imageA && rs.Status.Replicas != 0 {
				return false
			}
		}
		return true
	})

	if err := k8s.Delete(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the garbage collector to remove the Deployments", time.Minute, func() bool { return len(managedDeployments(t, ns)) == 0 })
}

// TestRolloutMidRun rolls a stage's workers to a new image while their tasks run. Every task must finish on its
// first attempt: a terminating pod drains instead of dropping what it works on.
func TestRolloutMidRun(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(1)), Timeout: "60s",
		Worker: &v1alpha1.StageWorker{Replicas: replicas(2, 2), Capacity: ptr(int32(2))}}
	p := createPipeline(t, ns, "roll", workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}), work)

	items := make([]map[string]int, 50)
	for i := range items {
		items[i] = map[string]int{"ms": 3000}
	}
	id := trigger(t, ns, "roll", map[string]any{"items": items})
	eventually(t, "tasks of the work stage to be assigned", 3*time.Minute, func() bool {
		run := getRun(t, id)
		return len(run.Stages) == 2 && run.Stages[1].Tasks.Assigned > 0
	})
	setStageImage(t, p, "work", imageB)

	requireTasks(t, id, waitRun(t, id, "succeeded", 5*time.Minute), "succeeded")
	tasks := runTasks(t, id, 1)
	if len(tasks) != 50 {
		t.Fatalf("stage 1 has %d tasks, want 50", len(tasks))
	}
	for i, task := range tasks {
		if task.State != "succeeded" || task.Attempt != 1 {
			t.Errorf("task %d: state %s attempt %d, want succeeded on attempt 1", i, task.State, task.Attempt)
		}
	}

	var d appsv1.Deployment
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "roll-work"}, &d); err != nil {
		t.Fatal(err)
	}
	eventually(t, "every worker pod to run image B", 2*time.Minute, func() bool {
		var pods corev1.PodList
		sel := labels.SelectorFromSet(d.Spec.Selector.MatchLabels)
		if err := k8s.List(t.Context(), &pods, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
			return false
		}
		for _, pod := range pods.Items {
			if pod.Spec.Containers[0].Image != imageB {
				return false
			}
		}
		return len(pods.Items) > 0
	})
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

// TestJobMode runs a stage as one Job per task, at most maxParallel at a time.
func TestJobMode(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem, MaxParallel: ptr(int32(2)),
		Worker: &v1alpha1.StageWorker{Mode: v1alpha1.WorkerModeJob, Env: []corev1.EnvVar{{Name: "E2E_SINGLE_TASK", Value: "true"}}}}
	createPipeline(t, ns, "jm", workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}), work)

	listJobs := func() []batchv1.Job {
		var jobs batchv1.JobList
		if err := k8s.List(t.Context(), &jobs, client.InNamespace(ns)); err != nil {
			t.Fatal(err)
		}
		return jobs.Items
	}

	items := []map[string]int{{"ms": 2000}, {"ms": 2000}, {"ms": 2000}}
	id := trigger(t, ns, "jm", map[string]any{"items": items})
	seen := map[string]bool{}
	maxActive := 0
	eventually(t, "the run to succeed", 5*time.Minute, func() bool {
		active := 0
		for _, job := range listJobs() {
			seen[job.Name] = true
			if job.DeletionTimestamp.IsZero() && !jobFinished(&job) {
				active++
			}
		}
		maxActive = max(maxActive, active)
		if run := getRun(t, id); run.State != "running" {
			if run.State != "succeeded" {
				t.Fatalf("run ended %s (%s), want succeeded", run.State, run.Error)
			}
			return true
		}
		return false
	})
	requireTasks(t, id, getRun(t, id), "succeeded")
	if maxActive > 2 {
		t.Errorf("saw %d active Jobs at once, want at most maxParallel 2", maxActive)
	}
	if len(seen) != 3 {
		t.Errorf("saw %d Jobs for 3 tasks", len(seen))
	}
	for _, d := range managedDeployments(t, ns) {
		if d.Name == "jm-work" {
			t.Errorf("the Job-mode stage has a Deployment %s", d.Name)
		}
	}

	// A failing task fails its run and its Job.
	failID := trigger(t, ns, "jm", map[string]any{"items": []map[string]any{{"fail": true}}})
	eventually(t, "the run to fail", 3*time.Minute, func() bool { return getRun(t, failID).State == "failed" })
	if failed := runTasks(t, failID, 1); len(failed) != 1 || failed[0].State != "failed" {
		t.Errorf("stage 1 tasks of the failed run = %+v, want one failed task", failed)
	}
	eventually(t, "a failed Job", time.Minute, func() bool {
		for _, job := range listJobs() {
			if job.Status.Failed == 1 {
				return true
			}
		}
		return false
	})

	// Finished Jobs are removed after WORKER_JOB_TTL (60 s in the dev environment).
	eventually(t, "the finished Jobs to be removed", 2*time.Minute+30*time.Second, func() bool { return len(listJobs()) == 0 })
}

// jwt matches the start of a ServiceAccount token, which the orchestrator must never log.
var jwt = regexp.MustCompile("eyJ[A-Za-z0-9_-]{8,}\\.[A-Za-z0-9_-]{8,}\\.")

// TestManagedWorkerCredentials proves that a managed worker authenticates with the token projected into its
// pod: no Secret and no per-pipeline setup, and no token in the orchestrator's logs (ADR-0014).
func TestManagedWorkerCredentials(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	since := metav1.Now()
	createPipeline(t, ns, "cred", workerStage("auth", v1alpha1.StageWorker{Replicas: replicas(1, 1)}))

	eventually(t, "the managed worker to register", 2*time.Minute, func() bool {
		var list struct {
			Workers []struct {
				Scope *struct{ Namespace string } `json:"scope"`
			} `json:"workers"`
		}
		getJSON(t, "/v1/workers?taskName=auth", &list)
		for _, w := range list.Workers {
			if w.Scope != nil && w.Scope.Namespace == ns {
				return true
			}
		}
		return false
	})

	var d appsv1.Deployment
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "cred-auth"}, &d); err != nil {
		t.Fatal(err)
	}
	var token *corev1.ServiceAccountTokenProjection
	for _, v := range d.Spec.Template.Spec.Volumes {
		if v.Name == "cello-token" && v.Projected != nil && len(v.Projected.Sources) == 1 {
			token = v.Projected.Sources[0].ServiceAccountToken
		}
	}
	if token == nil || token.Audience != "cello" {
		t.Fatalf("Deployment cred-auth projects %+v, want a cello-token volume with audience cello", token)
	}

	var secrets corev1.SecretList
	if err := k8s.List(t.Context(), &secrets, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	if len(secrets.Items) != 0 {
		t.Errorf("namespace %s has %d Secrets, want none: the credential is projected, not stored", ns, len(secrets.Items))
	}

	pods, err := kube.CoreV1().Pods("cello").List(t.Context(), metav1.ListOptions{LabelSelector: "app.kubernetes.io/name=orchestrator"})
	if err != nil || len(pods.Items) == 0 {
		t.Fatalf("list orchestrator pods: %d, %v", len(pods.Items), err)
	}
	for _, pod := range pods.Items {
		logs, err := kube.CoreV1().Pods("cello").GetLogs(pod.Name, &corev1.PodLogOptions{Container: "orchestrator", SinceTime: &since}).DoRaw(t.Context())
		if err != nil {
			t.Fatalf("logs of %s: %v", pod.Name, err)
		}
		if jwt.Match(logs) {
			t.Errorf("the logs of %s contain a ServiceAccount token", pod.Name)
		}
	}
}
