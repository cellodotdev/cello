//go:build e2e

package e2e

import (
	"net/url"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// TestScheduledRun lets the orchestrator start a run from the cron schedule of a Pipeline.
func TestScheduledRun(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	p := &v1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: "sched", Namespace: ns},
		Spec: v1alpha1.PipelineSpec{
			Schedule: "* * * * *",
			Stages: []v1alpha1.Stage{
				workerStage("tick", v1alpha1.StageWorker{Replicas: replicas(1, 1)}),
				workerStage("tock", v1alpha1.StageWorker{Replicas: replicas(1, 1)}),
			},
		},
	}
	if err := k8s.Create(t.Context(), p); err != nil {
		t.Fatalf("create pipeline: %v", err)
	}

	var id runID
	eventually(t, "a scheduled run", 150*time.Second, func() bool {
		var list struct {
			Runs []struct {
				ID          string     `json:"id"`
				ScheduledAt *time.Time `json:"scheduledAt"`
			} `json:"runs"`
		}
		q := url.Values{"namespace": {ns}, "pipeline": {"sched"}}
		if err := fetchJSON(t.Context(), "/v1/runs?"+q.Encode(), &list); err != nil {
			return false
		}
		for _, r := range list.Runs {
			if r.ScheduledAt != nil {
				id = runID(r.ID)
				return true
			}
		}
		return false
	})

	run := waitRun(t, id, "succeeded", 2*time.Minute)
	for i, tasks := range requireTasks(t, id, run, "succeeded") {
		if len(tasks) != 1 {
			t.Errorf("stage %d has %d tasks, want 1", i, len(tasks))
		}
	}
}

// TestFanOutFanIn splits one stage's output into a task per item and gathers the results in a last stage.
func TestFanOutFanIn(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(1)),
		Worker: &v1alpha1.StageWorker{Replicas: replicas(1, 2), Capacity: ptr(int32(2))}}
	createPipeline(t, ns, "fanio",
		workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}),
		work,
		workerStage("gather", v1alpha1.StageWorker{Replicas: replicas(1, 1)}))

	items := make([]map[string]int, 6)
	for i := range items {
		items[i] = map[string]int{"ms": 500}
	}
	id := trigger(t, ns, "fanio", map[string]any{"items": items})
	run := waitRun(t, id, "succeeded", 3*time.Minute)
	for i, want := range []int{1, 6, 1} {
		if got := run.Stages[i].Total; got != want {
			t.Errorf("stage %d total = %d, want %d", i, got, want)
		}
	}
	requireTasks(t, id, run, "succeeded")
}

// TestLostWorker kills the pod of a running task: the orchestrator expires the worker, releases the task and a
// replacement runs it on attempt 2.
func TestLostWorker(t *testing.T) {
	t.Parallel()
	ns := newNamespace(t)
	work := v1alpha1.Stage{Name: "work", Image: imageA, FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(1)),
		Worker: &v1alpha1.StageWorker{Replicas: replicas(1, 1), Capacity: ptr(int32(2))}}
	createPipeline(t, ns, "lost", workerStage("items", v1alpha1.StageWorker{Replicas: replicas(1, 1)}), work)

	id := trigger(t, ns, "lost", map[string]any{"items": []map[string]int{{"ms": 30000}, {"ms": 30000}}})
	eventually(t, "both tasks to be assigned", 3*time.Minute, func() bool {
		run := getRun(t, id)
		return len(run.Stages) == 2 && run.Stages[1].Tasks.Assigned == 2
	})
	pods := podsOf(t, ns, "lost-work")
	if len(pods) != 1 {
		t.Fatalf("lost-work has %d pods, want 1", len(pods))
	}
	deletePod(t, pods[0])

	run := waitRun(t, id, "succeeded", 4*time.Minute)
	stages := requireTasks(t, id, run, "succeeded")
	for _, task := range stages[1] {
		if task.Attempt != 2 {
			t.Errorf("task %s attempt = %d, want 2", task.ID, task.Attempt)
		}
	}
	released := 0
	for _, e := range runEvents(t, id) {
		if e.Type == "task_released" {
			released++
		}
	}
	if released < 2 {
		t.Errorf("%d task_released events, want at least 2", released)
	}
	if run.State != "succeeded" {
		t.Errorf("run state = %s", run.State)
	}
}

// deletePod removes the pod at once, without the grace period that would let it drain.
func deletePod(t *testing.T, pod corev1.Pod) {
	t.Helper()
	if err := kube.CoreV1().Pods(pod.Namespace).Delete(t.Context(), pod.Name, metav1.DeleteOptions{GracePeriodSeconds: ptr(int64(0))}); err != nil {
		t.Fatalf("delete pod %s: %v", pod.Name, err)
	}
}
