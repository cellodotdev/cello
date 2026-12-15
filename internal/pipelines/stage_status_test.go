package pipelines

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// fakeStageQueues is a StageStatusReader whose pauses and demand a test changes.
type fakeStageQueues struct {
	mu     sync.Mutex
	pauses []QueuePause
	demand []StageDemand
}

func (f *fakeStageQueues) ActivePauses(context.Context) ([]QueuePause, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]QueuePause(nil), f.pauses...), nil
}

func (f *fakeStageQueues) StageDemand(context.Context) ([]StageDemand, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]StageDemand(nil), f.demand...), nil
}

func (f *fakeStageQueues) set(pauses []QueuePause, demand ...StageDemand) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pauses, f.demand = pauses, demand
}

func getPipeline(t *testing.T, name string) v1alpha1.Pipeline {
	t.Helper()
	var got v1alpha1.Pipeline
	if err := k8sClient.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: name}, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

// createAcceptedPipeline creates the pipeline and waits until the reconciler has reported it and created its Deployments.
func createAcceptedPipeline(t *testing.T, p *v1alpha1.Pipeline) {
	t.Helper()
	if err := k8sClient.Create(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	eventually(t, "Accepted=True", func() bool {
		return meta.IsStatusConditionTrue(getPipeline(t, p.Name).Status.Conditions, "Accepted")
	})
	for _, s := range workerDeploymentStages(p) {
		eventually(t, "the worker Deployment", func() bool { _, ok := getWorkerDeployment(t, p.Name, s.Name); return ok })
	}
}

func newStatusSyncer(queues StageStatusReader) *StageStatusSyncer {
	return NewStageStatusSyncer(k8sClient, queues, time.Hour, slog.New(slog.DiscardHandler))
}

// setDeploymentReady reports ready of the Deployment's replicas as ready, like the Deployment controller would.
func setDeploymentReady(t *testing.T, pipeline, stage string, replicas, ready int32) {
	t.Helper()
	d, _ := getWorkerDeployment(t, pipeline, stage)
	d.Status = appsv1.DeploymentStatus{Replicas: replicas, ReadyReplicas: ready, AvailableReplicas: ready}
	if err := k8sClient.Status().Update(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
}

func TestStageStatusSyncerWritesAndClearsPausedUntil(t *testing.T) {
	ctx := t.Context()
	p := newPipeline("paused-stage",
		v1alpha1.Stage{Name: "pause-fetch", Image: "example/fetch"},
		v1alpha1.Stage{Name: "pause-score", Image: "example/score"},
	)
	createAcceptedPipeline(t, p)

	reader := &fakeStageQueues{}
	syncer := newStatusSyncer(reader)
	until := time.Now().Add(time.Minute).Truncate(time.Second).UTC()
	reader.set([]QueuePause{
		{Namespace: "default", Pipeline: p.Name, Name: "pause-score", Until: until.Add(500 * time.Millisecond)},
		{Namespace: "default", Pipeline: p.Name, Name: "unrelated-stage", Until: until},
		{Namespace: "default", Pipeline: "another-pipeline", Name: "pause-fetch", Until: until}, // same stage name, other pipeline
	})
	if err := syncer.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	got := getPipeline(t, p.Name)
	if len(got.Status.Stages) != 1 || got.Status.Stages[0].Name != "pause-score" ||
		got.Status.Stages[0].PausedUntil == nil || !got.Status.Stages[0].PausedUntil.Time.Equal(until) {
		t.Fatalf("status.stages = %+v, want pause-score paused until %v", got.Status.Stages, until)
	}
	if !meta.IsStatusConditionTrue(got.Status.Conditions, "Accepted") {
		t.Fatal("the patch dropped the Accepted condition")
	}
	if meta.FindStatusCondition(got.Status.Conditions, workersReady) != nil || got.Status.Workers != "" {
		t.Fatalf("a pipeline without managed workers reports workers: %q, %v", got.Status.Workers, got.Status.Conditions)
	}

	reader.set(nil)
	if err := syncer.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := getPipeline(t, p.Name); len(got.Status.Stages) != 0 {
		t.Fatalf("status.stages = %+v, want none once the pause is gone", got.Status.Stages)
	}
}

func TestStageStatusSyncerReportsReadyWorkers(t *testing.T) {
	p := newPipeline("ss-ready", workerStage("fetch", "example/fetch", 1, 3), v1alpha1.Stage{Name: "plain", Image: "example/plain"})
	createAcceptedPipeline(t, p)
	setDeploymentReady(t, p.Name, "fetch", 1, 1)
	reader := &fakeStageQueues{}
	reader.set(nil, StageDemand{Namespace: "default", Pipeline: p.Name, Stage: "fetch", Queued: 7, Assigned: 2})

	if err := newStatusSyncer(reader).Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	got := getPipeline(t, p.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, workersReady)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "Ready" || cond.Message != "all managed workers are ready" {
		t.Fatalf("WorkersReady = %+v, want True/Ready", cond)
	}
	if got.Status.Workers != "1/1" {
		t.Errorf("status.workers = %q, want 1/1", got.Status.Workers)
	}
	if len(got.Status.Stages) != 1 {
		t.Fatalf("status.stages = %+v, want only the managed stage", got.Status.Stages)
	}
	st := got.Status.Stages[0]
	if st.Name != "fetch" || *st.DesiredReplicas != 1 || *st.ReadyReplicas != 1 || *st.QueuedTasks != 7 || *st.ActiveTasks != 2 {
		t.Errorf("stage status = %+v, want fetch desired 1 ready 1 queued 7 active 2", st)
	}
}

func TestStageStatusSyncerReportsUnreadyWorkers(t *testing.T) {
	p := newPipeline("ss-unready", workerStage("fetch", "example/fetch", 2, 3))
	createAcceptedPipeline(t, p)
	setDeploymentReady(t, p.Name, "fetch", 2, 0)

	if err := newStatusSyncer(&fakeStageQueues{}).Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	got := getPipeline(t, p.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, workersReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "NotReady" || cond.Message != "stage fetch: 0/2 replicas ready" {
		t.Fatalf("WorkersReady = %+v, want False/NotReady naming stage fetch", cond)
	}
	if got.Status.Workers != "0/2" {
		t.Errorf("status.workers = %q, want 0/2", got.Status.Workers)
	}
}

func TestStageStatusSyncerKeepsPausesBesideWorkers(t *testing.T) {
	p := newPipeline("ss-both", v1alpha1.Stage{Name: "plain", Image: "example/plain"}, workerStage("fetch", "example/fetch", 1, 2))
	createAcceptedPipeline(t, p)
	reader := &fakeStageQueues{}
	until := time.Now().Add(time.Minute).Truncate(time.Second).UTC()
	reader.set([]QueuePause{{Namespace: "default", Pipeline: p.Name, Name: "plain", Until: until}, {Namespace: "default", Pipeline: p.Name, Name: "fetch", Until: until}})

	if err := newStatusSyncer(reader).Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	got := getPipeline(t, p.Name)
	if len(got.Status.Stages) != 2 || got.Status.Stages[0].Name != "plain" || got.Status.Stages[1].Name != "fetch" {
		t.Fatalf("status.stages = %+v, want plain then fetch in spec order", got.Status.Stages)
	}
	plain, fetch := got.Status.Stages[0], got.Status.Stages[1]
	if plain.PausedUntil == nil || plain.DesiredReplicas != nil {
		t.Errorf("plain = %+v, want a pause and no replicas", plain)
	}
	if fetch.PausedUntil == nil || fetch.DesiredReplicas == nil || *fetch.DesiredReplicas != 1 {
		t.Errorf("fetch = %+v, want a pause and desired replicas 1", fetch)
	}
}

func TestStageStatusSyncerReportsForeignDeployment(t *testing.T) {
	p := newPipeline("ss-missing", workerStage("fetch", "example/fetch", 1, 2))
	createAcceptedPipeline(t, p)
	// A Deployment that another owner controls is reported like a missing one: make the owned one foreign.
	d, _ := getWorkerDeployment(t, p.Name, "fetch")
	d.OwnerReferences = nil
	if err := k8sClient.Update(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	if err := newStatusSyncer(&fakeStageQueues{}).Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	cond := meta.FindStatusCondition(getPipeline(t, p.Name).Status.Conditions, workersReady)
	want := "stage fetch: deployment " + workerResourceName(p.Name, "fetch") + " not found or not managed by this pipeline"
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Message != want {
		t.Fatalf("WorkersReady = %+v, want False with %q", cond, want)
	}
}

func TestPipelineTableShowsWorkersReady(t *testing.T) {
	p := newPipeline("ss-table", workerStage("fetch", "example/fetch", 1, 2))
	createAcceptedPipeline(t, p)
	setDeploymentReady(t, p.Name, "fetch", 1, 1)
	if err := newStatusSyncer(&fakeStageQueues{}).Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	httpClient, err := rest.HTTPClientFor(restConfig)
	if err != nil {
		t.Fatal(err)
	}
	host := strings.TrimSuffix(restConfig.Host, "/") // envtest's host ends in a slash
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, host+"/apis/cello.dev/v1alpha1/namespaces/default/pipelines/"+p.Name, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io")
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var table metav1.Table
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatalf("decode table: %v\n%s", err, raw)
	}
	columns := map[string]int{}
	for i, def := range table.ColumnDefinitions {
		columns[def.Name] = i
	}
	ready, hasReady := columns["WorkersReady"]
	workers, hasWorkers := columns["Workers"]
	if !hasReady || !hasWorkers || len(table.Rows) != 1 || table.Rows[0].Cells[ready] != "True" || table.Rows[0].Cells[workers] != "1/1" {
		t.Fatalf("table = %+v, want WorkersReady True and Workers 1/1 in the row", table)
	}
}

func TestStageStatusSyncerReportsJobStagesWithoutReplicas(t *testing.T) {
	p := newPipeline("ss-jobs", jobStage(2))
	createAcceptedPipeline(t, p)
	reader := &fakeStageQueues{}
	reader.set(nil, StageDemand{Namespace: "default", Pipeline: p.Name, Stage: "convert", Queued: 4, Assigned: 2})

	if err := newStatusSyncer(reader).Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	got := getPipeline(t, p.Name)
	if len(got.Status.Stages) != 1 {
		t.Fatalf("status.stages = %+v, want the Job stage", got.Status.Stages)
	}
	st := got.Status.Stages[0]
	if st.DesiredReplicas != nil || st.ReadyReplicas != nil || *st.QueuedTasks != 4 || *st.ActiveTasks != 2 {
		t.Errorf("stage status = %+v, want queued 4 and active 2 without replicas", st)
	}
	if meta.FindStatusCondition(got.Status.Conditions, workersReady) != nil || got.Status.Workers != "" {
		t.Errorf("a pipeline with only Job stages reports workers: %q, %v", got.Status.Workers, got.Status.Conditions)
	}
}
