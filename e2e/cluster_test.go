//go:build e2e

package e2e

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// The tests in this file change the orchestrator itself (they kill or restart replicas), so they are not parallel: Go
// runs every non-parallel test to its end before it resumes the parallel ones. They are named TestCluster*, and each
// restores the replicas it disturbed.

const orchestratorNamespace = "cello"

// orchestratorPods lists the running, ready orchestrator pods.
func orchestratorPods(t *testing.T) []corev1.Pod {
	t.Helper()
	list, err := kube.CoreV1().Pods(orchestratorNamespace).List(context.Background(), metav1.ListOptions{LabelSelector: "app.kubernetes.io/name=orchestrator,app.kubernetes.io/component=orchestrator"})
	if err != nil {
		t.Fatalf("list orchestrator pods: %v", err)
	}
	var pods []corev1.Pod
	for _, pod := range list.Items {
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
			continue
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				pods = append(pods, pod)
			}
		}
	}
	return pods
}

// leaseHolder returns the name of the pod that holds the leader election Lease, and the Lease.
func leaseHolder(t *testing.T) (string, *coordinationv1.Lease) {
	t.Helper()
	lease, err := kube.CoordinationV1().Leases(orchestratorNamespace).Get(t.Context(), "orchestrator-leader", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get the leader Lease: %v", err)
	}
	if lease.Spec.HolderIdentity == nil {
		return "", lease
	}
	// The identity is <hostname>_<uuid>.
	pod, _, _ := strings.Cut(*lease.Spec.HolderIdentity, "_")
	return pod, lease
}

// forward opens a port-forward to the pod and returns the base URL of the local end. It closes when the test ends.
func forward(t *testing.T, pod string, port int) string {
	t.Helper()
	transport, upgrader, err := spdy.RoundTripperFor(restCfg)
	if err != nil {
		t.Fatal(err)
	}
	req := kube.CoreV1().RESTClient().Post().Resource("pods").Namespace(orchestratorNamespace).Name(pod).SubResource("portforward")
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, req.URL())
	stop, ready, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	pf, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{fmt.Sprintf("0:%d", port)}, stop, ready, io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	go func() { done <- pf.ForwardPorts() }()
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("port-forward to %s:%d: %v", pod, port, err)
	case <-time.After(30 * time.Second):
		t.Fatalf("port-forward to %s:%d: not ready after 30s", pod, port)
	}
	t.Cleanup(func() { close(stop) })
	ports, err := pf.GetPorts()
	if err != nil || len(ports) != 1 {
		t.Fatalf("port-forward to %s:%d: ports %v, %v", pod, port, ports, err)
	}
	return fmt.Sprintf("http://127.0.0.1:%d", ports[0].Local)
}

// statusOf returns the status code of GET base+path, with the API token when auth is set; 0 when the request failed.
// It does not use t.Context(), which is cancelled before cleanups run.
func statusOf(t *testing.T, base, path string, auth bool) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if auth {
		req.Header.Set("Authorization", "Bearer "+apiToken)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// scrape returns the body of GET base/metrics.
func scrape(t *testing.T, base string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("scrape %s: %v", base, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("scrape %s: status %d, %v", base, resp.StatusCode, err)
	}
	return string(body)
}

// metricValue returns the value of the series name with every one of labels, from a Prometheus text exposition.
func metricValue(body, name string, labels map[string]string) (float64, bool) {
	sc := bufio.NewScanner(strings.NewReader(body))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		rest, ok := strings.CutPrefix(line, name)
		if !ok || rest == "" || (rest[0] != '{' && rest[0] != ' ') {
			continue
		}
		var series, value string
		if rest[0] == '{' {
			end := strings.LastIndex(rest, "}")
			if end < 0 {
				continue
			}
			series, value = rest[:end+1], strings.TrimSpace(rest[end+1:])
		} else {
			value = strings.TrimSpace(rest)
		}
		match := true
		for k, v := range labels {
			if !strings.Contains(series, fmt.Sprintf(`%s=%q`, k, v)) {
				match = false
			}
		}
		if !match {
			continue
		}
		field, _, _ := strings.Cut(value, " ")
		f, err := strconv.ParseFloat(field, 64)
		if err != nil {
			continue
		}
		return f, true
	}
	return 0, false
}

// waitOrchestrators (like orchestratorPods) does not use t.Context(), which is cancelled before cleanups run, and the
// tests wait for replicas in their cleanups. It waits until the Deployment has n available replicas, all of the current pod template, and the Lease
// names one of the running pods.
func waitOrchestrators(t *testing.T, n int) {
	t.Helper()
	eventually(t, fmt.Sprintf("%d orchestrator replicas and a leader", n), 3*time.Minute, func() bool {
		d, err := kube.AppsV1().Deployments(orchestratorNamespace).Get(context.Background(), "orchestrator", metav1.GetOptions{})
		if err != nil || !deploymentSettled(d, n) {
			return false
		}
		lease, err := kube.CoordinationV1().Leases(orchestratorNamespace).Get(context.Background(), "orchestrator-leader", metav1.GetOptions{})
		if err != nil || lease.Spec.HolderIdentity == nil {
			return false
		}
		holder, _, _ := strings.Cut(*lease.Spec.HolderIdentity, "_")
		for _, pod := range orchestratorPods(t) {
			if pod.Name == holder {
				return len(orchestratorPods(t)) == n
			}
		}
		return false
	})
}

func deploymentSettled(d *appsv1.Deployment, n int) bool {
	want := int32(n)
	return d.Status.ObservedGeneration >= d.Generation && d.Status.Replicas == want && d.Status.UpdatedReplicas == want &&
		d.Status.AvailableReplicas == want && d.Status.ReadyReplicas == want
}

// workerIDs lists the ids of the workers of the task name in the namespace's scope.
func workerIDs(t *testing.T, ns, taskName string) []string {
	t.Helper()
	ids, err := fetchWorkerIDs(t.Context(), ns, taskName)
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func fetchWorkerIDs(ctx context.Context, ns, taskName string) ([]string, error) {
	var list struct {
		Workers []struct {
			ID    string `json:"id"`
			Scope *struct {
				Namespace string `json:"namespace"`
			} `json:"scope"`
		} `json:"workers"`
	}
	if err := fetchJSON(ctx, "/v1/workers?taskName="+url.QueryEscape(taskName), &list); err != nil {
		return nil, err
	}
	var ids []string
	for _, w := range list.Workers {
		if w.Scope != nil && w.Scope.Namespace == ns {
			ids = append(ids, w.ID)
		}
	}
	return ids, nil
}

// freshRunSucceeds proves the orchestrator works end to end: a new namespace, pipeline and run succeed.
func freshRunSucceeds(t *testing.T) {
	t.Helper()
	ns := newNamespace(t)
	createPipeline(t, ns, "health", workerStage("work", v1alpha1.StageWorker{Replicas: replicas(1, 1)}))
	id := trigger(t, ns, "health", []map[string]int{{"ms": 100}})
	requireTasks(t, id, waitRun(t, id, "succeeded", 2*time.Minute), "succeeded")
}

// TestClusterLeaderElection checks that two replicas serve the API, that only the leader runs the engine, and that a
// killed leader hands over within the lease duration plus the retry period.
func TestClusterLeaderElection(t *testing.T) {
	waitOrchestrators(t, 2)
	pods := orchestratorPods(t)
	if len(pods) != 2 {
		t.Fatalf("%d orchestrator pods, want 2", len(pods))
	}
	holder, lease := leaseHolder(t)
	if lease.Spec.LeaseDurationSeconds == nil {
		t.Fatal("the Lease has no leaseDurationSeconds")
	}
	leaseDuration := time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second

	metrics := map[string]string{}
	for _, pod := range pods {
		api := forward(t, pod.Name, 8080)
		if got := statusOf(t, api, "/readyz", false); got != http.StatusOK {
			t.Errorf("%s: GET /readyz = %d, want 200", pod.Name, got)
		}
		if got := statusOf(t, api, "/v1/runs", true); got != http.StatusOK {
			t.Errorf("%s: GET /v1/runs = %d, want 200", pod.Name, got)
		}
		metrics[pod.Name] = forward(t, pod.Name, 8082)
	}

	// The gauge is 1 exactly on the Lease holder, and only the leader's engine ticks.
	check := func(when string, wantTicking bool) {
		t.Helper()
		for name, base := range metrics {
			body := scrape(t, base)
			master, ok := metricValue(body, "leader_election_master_status", map[string]string{"name": "orchestrator-leader"})
			if !ok {
				t.Errorf("%s %s: no leader_election_master_status", when, name)
				continue
			}
			tick, _ := metricValue(body, "cello_engine_last_tick_timestamp_seconds", nil)
			leader := name == holder
			if leader != (master == 1) {
				t.Errorf("%s %s: leader_election_master_status = %v, but the Lease holder is %s", when, name, master, holder)
			}
			if leader && wantTicking && tick <= 0 {
				t.Errorf("%s %s: the leader's engine has not ticked", when, name)
			}
			if !leader && tick != 0 {
				t.Errorf("%s %s: a follower's engine ticked (%v)", when, name, tick)
			}
		}
	}
	check("before the run", true)
	freshRunSucceeds(t)
	check("after the run", true)

	t.Cleanup(func() { waitOrchestrators(t, 2) })
	killed := time.Now()
	if err := kube.CoreV1().Pods(orchestratorNamespace).Delete(t.Context(), holder, metav1.DeleteOptions{GracePeriodSeconds: ptr(int64(0))}); err != nil {
		t.Fatalf("delete the leader %s: %v", holder, err)
	}
	// The retry period of the chart's defaults is 2 s; 3 s of slack cover clock and API latency.
	bound := leaseDuration + 2*time.Second + 3*time.Second
	// Either surviving replica or the replacement pod may win the election once the Lease expires.
	eventually(t, "another replica to take the Lease", bound+10*time.Second, func() bool {
		got, _ := leaseHolder(t)
		return got != "" && got != holder
	})
	if elapsed := time.Since(killed); elapsed > bound {
		t.Errorf("the handover took %s, want at most %s (lease duration %s + retry period 2s + 3s slack)", elapsed, bound, leaseDuration)
	}
	freshRunSucceeds(t)
}

// TestClusterRollingRestart restarts every orchestrator replica while a run is in flight and workers hold polls. No task
// may be lost or delivered twice, no worker may expire, and every old pod must exit before the kubelet would kill it.
func TestClusterRollingRestart(t *testing.T) {
	waitOrchestrators(t, 2)
	t.Cleanup(func() { waitOrchestrators(t, 2) })

	ns := newNamespace(t)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(1)), Timeout: "2m",
		Worker: &v1alpha1.StageWorker{Replicas: replicas(2, 2), Capacity: ptr(int32(2))}}
	createPipeline(t, ns, "roll", workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}), work)
	// Never triggered: its worker holds a poll for the whole test, so a restart always finds held polls.
	createPipeline(t, ns, "roll-idle", workerStage("idle", v1alpha1.StageWorker{Replicas: replicas(1, 1)}))
	eventually(t, "the idle worker to register", 3*time.Minute, func() bool { return len(workerIDs(t, ns, "idle")) == 1 })

	items := make([]map[string]int, 40)
	for i := range items {
		items[i] = map[string]int{"ms": 4000}
	}
	id := trigger(t, ns, "roll", map[string]any{"items": items})
	eventually(t, "tasks of the work stage to be assigned", 3*time.Minute, func() bool {
		run := getRun(t, id)
		return len(run.Stages) == 2 && run.Stages[1].Tasks.Assigned > 0
	})

	before := map[string][]string{}
	for _, name := range []string{"items", "work", "idle"} {
		before[name] = workerIDs(t, ns, name)
		if len(before[name]) == 0 {
			t.Fatalf("no %s worker before the restart", name)
		}
	}
	old := map[string]bool{}
	for _, pod := range orchestratorPods(t) {
		old[pod.Name] = true
	}

	patch := fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{"cello.dev/restarted-at":%q}}}}}`, time.Now().Format(time.RFC3339Nano))
	if _, err := kube.AppsV1().Deployments(orchestratorNamespace).Patch(t.Context(), "orchestrator", types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		t.Fatalf("restart the orchestrator: %v", err)
	}

	// The API stamps deletionTimestamp with the request time plus the grace period: the time of the SIGKILL.
	deadlines := map[string]time.Time{}
	eventually(t, "every old orchestrator pod to exit", 5*time.Minute, func() bool {
		gone := 0
		for name := range old {
			pod, err := kube.CoreV1().Pods(orchestratorNamespace).Get(t.Context(), name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				if dl, ok := deadlines[name]; ok && time.Now().After(dl) {
					t.Errorf("pod %s was still there after its termination deadline %s", name, dl.Format(time.RFC3339))
				}
				gone++
				continue
			}
			if err == nil && pod.DeletionTimestamp != nil {
				if _, ok := deadlines[name]; !ok {
					deadlines[name] = pod.DeletionTimestamp.Time
				}
			}
		}
		return gone == len(old)
	})
	eventually(t, "the rollout to complete", 3*time.Minute, func() bool {
		d, err := kube.AppsV1().Deployments(orchestratorNamespace).Get(t.Context(), "orchestrator", metav1.GetOptions{})
		return err == nil && deploymentSettled(d, 2)
	})

	run := waitRun(t, id, "succeeded", 5*time.Minute)
	for i, tasks := range requireTasks(t, id, run, "succeeded") {
		for _, task := range tasks {
			if task.Attempt != 1 {
				t.Errorf("stage %d task %s ran on attempt %d, want 1: it was lost or redelivered", i, task.ID, task.Attempt)
			}
		}
	}
	for _, e := range runEvents(t, id) {
		if e.Type == "task_released" {
			t.Errorf("run event %d is task_released: a task was given back during the restart", e.Seq)
		}
	}
	for name, ids := range before {
		now := map[string]bool{}
		for _, w := range workerIDs(t, ns, name) {
			now[w] = true
		}
		for _, w := range ids {
			if !now[w] {
				t.Errorf("%s worker %s expired during the restart", name, w)
			}
		}
	}
	freshRunSucceeds(t)
}

// fanOutPipeline creates a pipeline "fan" of an items stage and a work stage on two pods of capacity capacity each, and
// starts a run of n items that take itemMS each.
func fanOutPipeline(t *testing.T, n, itemMS int, capacity int32) (ns string, id runID) {
	t.Helper()
	ns = newNamespace(t)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(1)), Timeout: "2m",
		Worker: &v1alpha1.StageWorker{Replicas: replicas(2, 2), Capacity: ptr(capacity)}}
	createPipeline(t, ns, "fan", workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}), work)
	items := make([]map[string]int, n)
	for i := range items {
		items[i] = map[string]int{"ms": itemMS}
	}
	id = trigger(t, ns, "fan", map[string]any{"items": items})
	eventually(t, "tasks of the work stage to be assigned", 3*time.Minute, func() bool {
		run := getRun(t, id)
		return len(run.Stages) == 2 && run.Stages[1].Tasks.Assigned > 0
	})
	return ns, id
}

// TestClusterLeaderKilledDuringFanOut kills the leader while a fan-out runs: the other replica takes over, the run
// finishes, and every task has exactly one accepted result.
func TestClusterLeaderKilledDuringFanOut(t *testing.T) {
	waitOrchestrators(t, 2)
	t.Cleanup(func() { waitOrchestrators(t, 2) })

	_, id := fanOutPipeline(t, 30, 3000, 3)
	holder, _ := leaseHolder(t)
	if err := kube.CoreV1().Pods(orchestratorNamespace).Delete(t.Context(), holder, metav1.DeleteOptions{GracePeriodSeconds: ptr(int64(0))}); err != nil {
		t.Fatalf("delete the leader %s: %v", holder, err)
	}

	run := waitRun(t, id, "succeeded", 5*time.Minute)
	requireOneAcceptedResult(t, id, run)
	waitOrchestrators(t, 2)
	freshRunSucceeds(t)
}

// TestClusterPostgresRestart deletes the Postgres pod under a running fan-out. The orchestrator answers 503 meanwhile,
// workers keep their sessions, and the run finishes with every task on its first delivery.
func TestClusterPostgresRestart(t *testing.T) {
	waitOrchestrators(t, 2)
	postgresReady := func() bool {
		sts, err := kube.AppsV1().StatefulSets(orchestratorNamespace).Get(context.Background(), "postgres", metav1.GetOptions{})
		return err == nil && sts.Status.ObservedGeneration >= sts.Generation && sts.Status.ReadyReplicas == 1 && sts.Status.UpdatedReplicas == 1
	}
	t.Cleanup(func() {
		eventually(t, "postgres to be ready", 3*time.Minute, postgresReady)
		for _, pod := range orchestratorPods(t) {
			base := forward(t, pod.Name, 8080)
			eventually(t, pod.Name+" to be ready", 30*time.Second, func() bool { return statusOf(t, base, "/readyz", false) == http.StatusOK })
		}
	})

	ns, id := fanOutPipeline(t, 20, 3000, 2)
	before := workerIDs(t, ns, "work")
	if len(before) == 0 {
		t.Fatal("no work workers before the restart")
	}
	// Wait for the old pod to be gone, so that the readiness below is the new one's.
	old, err := kube.CoreV1().Pods(orchestratorNamespace).Get(t.Context(), "postgres-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := kube.CoreV1().Pods(orchestratorNamespace).Delete(t.Context(), "postgres-0", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete postgres-0: %v", err)
	}
	eventually(t, "the new postgres pod to be ready", 4*time.Minute, func() bool {
		pod, err := kube.CoreV1().Pods(orchestratorNamespace).Get(context.Background(), "postgres-0", metav1.GetOptions{})
		return err == nil && pod.UID != old.UID && postgresReady()
	})

	run := waitRun(t, id, "succeeded", 5*time.Minute)
	requireOneAcceptedResult(t, id, run)
	listed := map[string]bool{}
	for _, w := range workerIDs(t, ns, "work") {
		listed[w] = true
	}
	for _, w := range before {
		if !listed[w] {
			t.Errorf("worker %s expired during the database restart", w)
		}
	}
	freshRunSucceeds(t)
}
