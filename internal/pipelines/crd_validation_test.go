package pipelines

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// TestCRDStageValidation creates pipelines whose second stage is stage and checks the API server's verdict:
// the schema's bounds and CEL rules are the contract of ADR-0005.
func TestCRDStageValidation(t *testing.T) {
	retry := func(maxAttempts int32, b *v1alpha1.Backoff) *v1alpha1.Retry {
		return &v1alpha1.Retry{MaxAttempts: maxAttempts, Backoff: b}
	}
	tests := []struct {
		name    string
		stage   v1alpha1.Stage
		invalid bool
	}{
		{name: "retry with exponential backoff and cap", stage: v1alpha1.Stage{Retry: retry(3, &v1alpha1.Backoff{Type: v1alpha1.BackoffExponential, Initial: "30s", Max: "10m"})}},
		{name: "retry with fixed backoff", stage: v1alpha1.Stage{Retry: retry(2, &v1alpha1.Backoff{Type: v1alpha1.BackoffFixed, Initial: "5s"})}},
		{name: "retry without backoff", stage: v1alpha1.Stage{Retry: retry(100, nil)}},
		{name: "maxAttempts zero", stage: v1alpha1.Stage{Retry: retry(0, nil)}, invalid: true},
		{name: "maxAttempts above 100", stage: v1alpha1.Stage{Retry: retry(101, nil)}, invalid: true},
		{name: "backoff initial below 1s", stage: v1alpha1.Stage{Retry: retry(2, &v1alpha1.Backoff{Type: v1alpha1.BackoffFixed, Initial: "500ms"})}, invalid: true},
		{name: "backoff initial not a duration", stage: v1alpha1.Stage{Retry: retry(2, &v1alpha1.Backoff{Type: v1alpha1.BackoffFixed, Initial: "soon"})}, invalid: true},
		{name: "backoff max with fixed type", stage: v1alpha1.Stage{Retry: retry(2, &v1alpha1.Backoff{Type: v1alpha1.BackoffFixed, Initial: "5s", Max: "1m"})}, invalid: true},
		{name: "backoff max below initial", stage: v1alpha1.Stage{Retry: retry(2, &v1alpha1.Backoff{Type: v1alpha1.BackoffExponential, Initial: "1m", Max: "30s"})}, invalid: true},
		{name: "unknown backoff type", stage: v1alpha1.Stage{Retry: retry(2, &v1alpha1.Backoff{Type: "Linear", Initial: "5s"})}, invalid: true},
		{name: "timeout", stage: v1alpha1.Stage{Timeout: "5m"}},
		{name: "timeout below 1s", stage: v1alpha1.Stage{Timeout: "999ms"}, invalid: true},
		{name: "fanOut PerItem with batchSize and maxParallel", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(500)), MaxParallel: ptr(int32(4))}},
		{name: "maxParallel on a plain stage", stage: v1alpha1.Stage{MaxParallel: ptr(int32(1))}},
		{name: "batchSize without fanOut", stage: v1alpha1.Stage{BatchSize: ptr(int32(2))}, invalid: true},
		{name: "batchSize with PerAvailableWorker", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerAvailableWorker, BatchSize: ptr(int32(2))}, invalid: true},
		{name: "batchSize zero", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(0))}, invalid: true},
		{name: "batchSize above 10000", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(10001))}, invalid: true},
		{name: "Continue with maxFailedPercent", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, FailurePolicy: v1alpha1.FailContinue, MaxFailedPercent: ptr(int32(5))}},
		{name: "Continue with maxFailedPercent 0 and 100", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerAvailableWorker, FailurePolicy: v1alpha1.FailContinue, MaxFailedPercent: ptr(int32(0))}},
		{name: "explicit FailFast", stage: v1alpha1.Stage{FailurePolicy: v1alpha1.FailFast}},
		{name: "Continue without fanOut", stage: v1alpha1.Stage{FailurePolicy: v1alpha1.FailContinue}, invalid: true},
		{name: "maxFailedPercent without failurePolicy", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, MaxFailedPercent: ptr(int32(5))}, invalid: true},
		{name: "maxFailedPercent with FailFast", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, FailurePolicy: v1alpha1.FailFast, MaxFailedPercent: ptr(int32(5))}, invalid: true},
		{name: "maxFailedPercent above 100", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, FailurePolicy: v1alpha1.FailContinue, MaxFailedPercent: ptr(int32(101))}, invalid: true},
		{name: "unknown failurePolicy", stage: v1alpha1.Stage{FanOut: v1alpha1.FanOutPerItem, FailurePolicy: "Ignore"}, invalid: true},
		{name: "rateLimit max and period", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Max: ptr(int32(1000)), Period: "1s"}}},
		{name: "rateLimit pause only", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Pause: &v1alpha1.RateLimitPause{Initial: "30s", Max: "5m"}}}},
		{name: "rateLimit with all three", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Max: ptr(int32(5)), Period: "1m", Pause: &v1alpha1.RateLimitPause{Initial: "30s", Max: "30s"}}}},
		{name: "rateLimit empty", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{}}, invalid: true},
		{name: "rateLimit max without period", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Max: ptr(int32(5))}}, invalid: true},
		{name: "rateLimit period without max", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Period: "1s", Pause: &v1alpha1.RateLimitPause{Initial: "30s", Max: "5m"}}}, invalid: true},
		{name: "rateLimit max zero", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Max: ptr(int32(0)), Period: "1s"}}, invalid: true},
		{name: "rateLimit period below 1s", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Max: ptr(int32(1)), Period: "500ms"}}, invalid: true},
		{name: "pause max below initial", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Pause: &v1alpha1.RateLimitPause{Initial: "1m", Max: "30s"}}}, invalid: true},
		{name: "pause without max", stage: v1alpha1.Stage{RateLimit: &v1alpha1.RateLimit{Pause: &v1alpha1.RateLimitPause{Initial: "1m"}}}, invalid: true},
		{name: "maxParallel zero", stage: v1alpha1.Stage{MaxParallel: ptr(int32(0))}, invalid: true},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.stage.Name, tt.stage.Image = "second", "example/second"
			p := newPipeline(fmt.Sprintf("crd-stage-%d", i), v1alpha1.Stage{Name: "first", Image: "example/first"}, tt.stage)
			err := k8sClient.Create(t.Context(), p)
			if invalid := apierrors.IsInvalid(err); invalid != tt.invalid || (err != nil && !invalid) {
				t.Fatalf("Create: err = %v, want invalid: %v", err, tt.invalid)
			}
		})
	}
}

func TestCRDAcceptsRunTimeout(t *testing.T) {
	for i, tt := range []struct {
		timeout v1alpha1.Duration
		invalid bool
	}{{"6h", false}, {"500ms", true}} {
		p := newPipeline(fmt.Sprintf("crd-run-timeout-%d", i), v1alpha1.Stage{Name: "first", Image: "example/first"})
		p.Spec.RunTimeout = tt.timeout
		err := k8sClient.Create(t.Context(), p)
		if invalid := apierrors.IsInvalid(err); invalid != tt.invalid || (err != nil && !invalid) {
			t.Fatalf("Create with runTimeout %q: err = %v, want invalid: %v", tt.timeout, err, tt.invalid)
		}
	}
}

func TestCRDHistoryLimit(t *testing.T) {
	tests := []struct {
		name    string
		limit   *v1alpha1.HistoryLimit
		invalid bool
	}{
		{"succeeded only", &v1alpha1.HistoryLimit{Succeeded: ptr(int32(5))}, false},
		{"failed only", &v1alpha1.HistoryLimit{Failed: ptr(int32(20))}, false},
		{"both, zero allowed", &v1alpha1.HistoryLimit{Succeeded: ptr(int32(0)), Failed: ptr(int32(0))}, false},
		{"empty", &v1alpha1.HistoryLimit{}, true},
		{"negative", &v1alpha1.HistoryLimit{Succeeded: ptr(int32(-1))}, true},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPipeline(fmt.Sprintf("crd-history-%d", i), v1alpha1.Stage{Name: "first", Image: "example/first"})
			p.Spec.HistoryLimit = tt.limit
			err := k8sClient.Create(t.Context(), p)
			if invalid := apierrors.IsInvalid(err); invalid != tt.invalid || (err != nil && !invalid) {
				t.Fatalf("Create: err = %v, want invalid: %v", err, tt.invalid)
			}
		})
	}
}

func TestCRDRejectsMoreThan64Stages(t *testing.T) {
	stages := make([]v1alpha1.Stage, 65)
	for i := range stages {
		stages[i] = v1alpha1.Stage{Name: fmt.Sprintf("s%d", i), Image: "example/x"}
	}
	if err := k8sClient.Create(t.Context(), newPipeline("crd-65-stages", stages...)); !apierrors.IsInvalid(err) {
		t.Fatalf("Create with 65 stages: err = %v, want Invalid", err)
	}
	if err := k8sClient.Create(t.Context(), newPipeline("crd-64-stages", stages[:64]...)); err != nil {
		t.Fatalf("Create with 64 stages: err = %v", err)
	}
}

func TestCRDWorkerValidation(t *testing.T) {
	replicas := func(lo, hi int32) *v1alpha1.WorkerReplicas { return &v1alpha1.WorkerReplicas{Min: lo, Max: hi} }
	tests := []struct {
		name        string
		worker      v1alpha1.StageWorker
		maxParallel *int32
		wantMessage string // empty: the pipeline must be accepted
	}{
		{name: "min above max", worker: v1alpha1.StageWorker{Replicas: replicas(3, 1)}, wantMessage: "min must be at most max"},
		{name: "capacity zero", worker: v1alpha1.StageWorker{Replicas: replicas(0, 1), Capacity: ptr(int32(0))}, wantMessage: "capacity"},
		{name: "capacity above 1024", worker: v1alpha1.StageWorker{Replicas: replicas(0, 1), Capacity: ptr(int32(1025))}, wantMessage: "capacity"},
		{name: "capacity 1", worker: v1alpha1.StageWorker{Replicas: replicas(0, 1), Capacity: ptr(int32(1))}},
		{name: "capacity 1024", worker: v1alpha1.StageWorker{Replicas: replicas(0, 1), Capacity: ptr(int32(1024))}},
		{name: "max zero", worker: v1alpha1.StageWorker{Replicas: replicas(0, 0)}, wantMessage: "max"},
		{name: "without replicas", worker: v1alpha1.StageWorker{}, wantMessage: "replicas is required with mode Deployment"},
		{name: "explicit mode Deployment", worker: v1alpha1.StageWorker{Mode: v1alpha1.WorkerModeDeployment, Replicas: replicas(0, 2)}},
		{name: "mode Job", worker: v1alpha1.StageWorker{Mode: v1alpha1.WorkerModeJob}, maxParallel: ptr(int32(3))},
		{name: "mode Job with capacity 1", worker: v1alpha1.StageWorker{Mode: v1alpha1.WorkerModeJob, Capacity: ptr(int32(1))}, maxParallel: ptr(int32(3))},
		{name: "mode Job without maxParallel", worker: v1alpha1.StageWorker{Mode: v1alpha1.WorkerModeJob}, wantMessage: "maxParallel is required with worker mode Job"},
		{name: "mode Job with replicas", worker: v1alpha1.StageWorker{Mode: v1alpha1.WorkerModeJob, Replicas: replicas(0, 2)}, maxParallel: ptr(int32(3)), wantMessage: "replicas is not allowed with mode Job"},
		{name: "mode Job with capacity 2", worker: v1alpha1.StageWorker{Mode: v1alpha1.WorkerModeJob, Capacity: ptr(int32(2))}, maxParallel: ptr(int32(3)), wantMessage: "capacity must be 1 with mode Job"},
		{name: "unknown mode", worker: v1alpha1.StageWorker{Mode: "StatefulSet", Replicas: replicas(0, 2)}, wantMessage: "mode"},
		{name: "all fields", worker: v1alpha1.StageWorker{
			Replicas:                      replicas(0, 5),
			Capacity:                      ptr(int32(4)),
			Env:                           []corev1.EnvVar{{Name: "A", Value: "b"}},
			EnvFrom:                       []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "cm"}}}},
			Resources:                     &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m")}},
			ServiceAccountName:            "worker",
			ImagePullSecrets:              []corev1.LocalObjectReference{{Name: "pull"}},
			NodeSelector:                  map[string]string{"pool": "workers"},
			Tolerations:                   []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
			TerminationGracePeriodSeconds: ptr(int64(120)),
			PodLabels:                     map[string]string{"team": "data"},
			PodAnnotations:                map[string]string{"note": "x"},
		}},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPipeline(fmt.Sprintf("crd-worker-%d", i), v1alpha1.Stage{Name: "first", Image: "example/first", MaxParallel: tt.maxParallel, Worker: &tt.worker})
			err := k8sClient.Create(t.Context(), p)
			if tt.wantMessage == "" {
				if err != nil {
					t.Fatalf("Create: %v", err)
				}
				return
			}
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), tt.wantMessage) {
				t.Fatalf("Create: err = %v, want invalid containing %q", err, tt.wantMessage)
			}
		})
	}
}

func TestExamplePipelinesApply(t *testing.T) {
	files, err := filepath.Glob("../../deploy/k8s/examples/pipeline-*.yaml")
	if err != nil || len(files) == 0 {
		t.Fatalf("glob examples: %v (%d files)", err, len(files))
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			f, err := os.Open(file)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			var p v1alpha1.Pipeline
			if err := yaml.NewYAMLOrJSONDecoder(f, 4096).Decode(&p); err != nil {
				t.Fatalf("decode: %v", err)
			}
			p.Namespace = "default"
			p.Name = "example-" + p.Name
			if err := k8sClient.Create(t.Context(), &p, client.DryRunAll); err != nil {
				t.Fatalf("dry-run Create: %v", err)
			}
		})
	}
}
