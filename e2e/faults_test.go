//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// deployProxy runs the fault proxy of the e2e worker image (a TCP forwarder to the orchestrator that cutTraffic cuts)
// in the namespace and returns the base URL a worker reaches the orchestrator through.
func deployProxy(t *testing.T, ns string) string {
	t.Helper()
	labels := map[string]string{"app": "e2e-proxy"}
	hardened := &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr(false),
		ReadOnlyRootFilesystem:   ptr(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-proxy", Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   ptr(true),
						RunAsUser:      ptr(int64(65532)),
						RunAsGroup:     ptr(int64(65532)),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:            "proxy",
						Image:           imageA,
						Args:            []string{"proxy"},
						Env:             []corev1.EnvVar{{Name: "E2E_PROXY_UPSTREAM", Value: "orchestrator.cello.svc:8080"}},
						Ports:           []corev1.ContainerPort{{Name: "proxy", ContainerPort: 8080}, {Name: "control", ContainerPort: 9090}},
						SecurityContext: hardened,
						ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
							HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(9090)},
						}},
					}},
				},
			},
		},
	}
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-proxy", Namespace: ns},
		Spec: corev1.ServiceSpec{
			Selector: labels,
			Ports: []corev1.ServicePort{
				{Name: "proxy", Port: 8080, TargetPort: intstr.FromString("proxy")},
				{Name: "control", Port: 9090, TargetPort: intstr.FromString("control")},
			},
		},
	}
	for _, obj := range []client.Object{d, svc} {
		if err := k8s.Create(t.Context(), obj); err != nil {
			t.Fatalf("create %T e2e-proxy: %v", obj, err)
		}
	}
	eventually(t, "the fault proxy to be available", 2*time.Minute, func() bool {
		var got appsv1.Deployment
		return k8s.Get(t.Context(), client.ObjectKeyFromObject(d), &got) == nil && got.Status.AvailableReplicas == 1
	})
	return fmt.Sprintf("http://e2e-proxy.%s.svc:8080", ns)
}

// cutTraffic makes the fault proxy of the namespace drop every connection and refuse new ones for d.
func cutTraffic(t *testing.T, ns string, d time.Duration) {
	t.Helper()
	_, err := kube.CoreV1().Services(ns).ProxyGet("http", "e2e-proxy", "9090", "/cut", map[string]string{"seconds": fmt.Sprint(int(d.Seconds()))}).DoRaw(t.Context())
	if err != nil {
		t.Fatalf("cut the traffic: %v", err)
	}
}

// taskRecord is GET /v1/tasks/{id}: the worker of an assigned task, and the e2e worker's output of a finished one.
type taskRecord struct {
	Attempt  int    `json:"attempt"`
	WorkerID string `json:"workerId"`
	Output   struct {
		Pod     string `json:"pod"`
		Attempt int    `json:"attempt"`
	} `json:"output"`
}

func fetchTask(t *testing.T, id string) taskRecord {
	t.Helper()
	var raw struct {
		Attempt  int             `json:"attempt"`
		WorkerID string          `json:"workerId"`
		Output   json.RawMessage `json:"output"`
	}
	getJSON(t, "/v1/tasks/"+id, &raw)
	rec := taskRecord{Attempt: raw.Attempt, WorkerID: raw.WorkerID}
	if len(raw.Output) > 0 && raw.Output[0] == '{' {
		if err := json.Unmarshal(raw.Output, &rec.Output); err != nil {
			t.Fatalf("task %s output %s: %v", id, raw.Output, err)
		}
	}
	return rec
}

// taskOutput returns the pod and the delivery attempt that produced the result of a finished task of a "work" stage.
func taskOutput(t *testing.T, id string) (pod string, attempt int) {
	t.Helper()
	rec := fetchTask(t, id)
	return rec.Output.Pod, rec.Output.Attempt
}

// requireOneAcceptedResult requires every task of the run, but the "items" stage's, to be succeeded with the result of its
// final delivery: the orchestrator refuses a result of an earlier delivery (409), so the output's attempt equals the
// task's.
func requireOneAcceptedResult(t *testing.T, id runID, run runDetail) {
	t.Helper()
	for i, tasks := range requireTasks(t, id, run, "succeeded") {
		if run.Stages[i].Name == "items" {
			continue
		}
		for _, task := range tasks {
			if _, attempt := taskOutput(t, task.ID); attempt != task.Attempt {
				t.Errorf("stage %d task %s is on attempt %d but its result came from delivery %d", i, task.ID, task.Attempt, attempt)
			}
		}
	}
}

// workerPodOf returns the name of the pod of the worker (the Go SDK names a worker after its hostname).
func workerPodOf(t *testing.T, ns, taskName, workerID string) string {
	t.Helper()
	var list struct {
		Workers []struct {
			ID    string `json:"id"`
			Name  string `json:"name"`
			Scope *struct {
				Namespace string `json:"namespace"`
			} `json:"scope"`
		} `json:"workers"`
	}
	getJSON(t, "/v1/workers?taskName="+taskName, &list)
	for _, w := range list.Workers {
		if w.ID == workerID && w.Scope != nil && w.Scope.Namespace == ns {
			return w.Name
		}
	}
	t.Fatalf("no worker %s for %s in %s", workerID, taskName, ns)
	return ""
}

// TestFaultWorkerKilled kills the pod that runs a task: the worker expires, the task is released and a replacement pod
// runs it on attempt 2, and only that delivery's result is accepted.
func TestFaultWorkerKilled(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(1)),
		Worker: &v1alpha1.StageWorker{Replicas: replicas(2, 2), Capacity: ptr(int32(1))}}
	createPipeline(t, ns, "wk", workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}), work)

	id := trigger(t, ns, "wk", map[string]any{"items": []map[string]int{{"ms": 20000}}})
	eventually(t, "the task to be assigned", 3*time.Minute, func() bool {
		run := getRun(t, id)
		return len(run.Stages) == 2 && run.Stages[1].Tasks.Assigned == 1
	})
	task := runTasks(t, id, 1)[0]
	killed := workerPodOf(t, ns, "work", fetchTask(t, task.ID).WorkerID)
	deletePod(t, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: killed}})

	run := waitRun(t, id, "succeeded", 4*time.Minute)
	requireOneAcceptedResult(t, id, run)
	task = runTasks(t, id, 1)[0]
	pod, _ := taskOutput(t, task.ID)
	if task.Attempt != 2 || pod == killed {
		t.Errorf("task attempt %d on pod %s, want attempt 2 on a pod other than the killed %s", task.Attempt, pod, killed)
	}
}

// TestFaultTrafficCut cuts the network between a worker and the orchestrator for longer than the worker timeout: the
// orchestrator expires the worker and releases its tasks, the worker registers again, and the tasks finish on attempt 2.
func TestFaultTrafficCut(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	through := deployProxy(t, ns)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(1)),
		Worker: &v1alpha1.StageWorker{Replicas: replicas(1, 1), Capacity: ptr(int32(2)),
			Env: []corev1.EnvVar{{Name: "E2E_ORCHESTRATOR_URL", Value: through}}}}
	createPipeline(t, ns, "cut", workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}), work)

	id := trigger(t, ns, "cut", map[string]any{"items": []map[string]int{{"ms": 30000}, {"ms": 30000}}})
	eventually(t, "both tasks to be assigned", 3*time.Minute, func() bool {
		run := getRun(t, id)
		return len(run.Stages) == 2 && run.Stages[1].Tasks.Assigned == 2
	})
	before := workerIDs(t, ns, "work")
	if len(before) != 1 {
		t.Fatalf("%d work workers before the cut, want 1", len(before))
	}

	// WORKER_TIMEOUT is 15 s in the e2e cluster; the sweep runs every 5 s.
	cutTraffic(t, ns, 30*time.Second)
	eventually(t, "the worker to register again under a new id", 3*time.Minute, func() bool {
		ids, err := fetchWorkerIDs(t.Context(), ns, "work")
		return err == nil && len(ids) == 1 && ids[0] != before[0]
	})

	run := waitRun(t, id, "succeeded", 4*time.Minute)
	stages := requireTasks(t, id, run, "succeeded")
	for _, task := range stages[1] {
		if task.Attempt != 2 {
			t.Errorf("task %s attempt = %d, want 2", task.ID, task.Attempt)
		}
	}
	requireOneAcceptedResult(t, id, run)
}
