package pipelines

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// Labels and annotations of the objects the orchestrator creates for managed workers (ADR-0013).
const (
	labelManagedBy         = "app.kubernetes.io/managed-by"
	managedByValue         = "cello-orchestrator"
	labelPartOf            = "app.kubernetes.io/part-of"
	partOfValue            = "cello"
	labelName              = "app.kubernetes.io/name"
	nameValue              = "cello-worker"
	labelPipeline          = "cello.dev/pipeline"
	labelStage             = "cello.dev/stage"
	annotationTemplateHash = "cello.dev/template-hash"
	labelMode              = "cello.dev/mode"
	modeJob                = "Job"

	// defaultGracePeriod is the pod's terminationGracePeriodSeconds when neither the worker block nor a stage
	// timeout asks for more: Kubernetes' own default.
	defaultGracePeriod = 30
	// drainReserve is what the kubelet's grace period keeps for the worker's deregistration after its drain.
	drainReserve = 10
	// timeoutReserve is how long past the stage timeout a pod may take to stop, so that a task that runs
	// to its deadline finishes before the kubelet kills the pod.
	timeoutReserve = 15

	// workerNameLimit keeps pod names (Deployment name + "-<10>-<5>") within 63 characters, so that
	// the pod name, which is the SDK's default worker name, identifies the registered worker.
	workerNameLimit = 47

	// The projected ServiceAccount token workers authenticate with (ADR-0014). The kubelet rewrites the file
	// before it expires and the SDKs read it again for every request.
	tokenVolumeName        = "cello-token"
	tmpVolumeName          = "tmp"
	tokenMountPath         = "/var/run/secrets/cello.dev/serviceaccount" //nolint:gosec // a mount path, not a credential
	tokenPath              = "token"
	tokenExpirationSeconds = int64(3600)
)

// WorkerSettings are the orchestrator-wide values the managed worker pods are rendered with.
type WorkerSettings struct {
	// OrchestratorURL is the address workers register at.
	OrchestratorURL string
	// TokenAudience is the audience of the projected ServiceAccount token workers authenticate with (AUTH_AUDIENCE, ADR-0014).
	TokenAudience string
}

// ManagedWorkerSelector selects every object the orchestrator created for managed workers. The app
// restricts the manager cache to it.
func ManagedWorkerSelector() labels.Selector {
	return labels.SelectorFromSet(labels.Set{labelManagedBy: managedByValue})
}

// shorten returns s when it fits limit characters; otherwise a prefix of s followed by a hash of s,
// so that two long names with a common prefix stay distinct.
func shorten(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	sum := sha256.Sum256([]byte(s))
	return strings.TrimRight(s[:limit-9], "-.") + "-" + hex.EncodeToString(sum[:])[:8]
}

// workerResourceName is the name of the Deployment (or the prefix of the Jobs) of a managed stage.
func workerResourceName(pipeline, stage string) string {
	return shorten(strings.ReplaceAll(pipeline, ".", "-")+"-"+stage, workerNameLimit)
}

// workerSelectorLabels identify the objects of one managed stage.
func workerSelectorLabels(p *v1alpha1.Pipeline, s v1alpha1.Stage) map[string]string {
	return map[string]string{
		labelManagedBy: managedByValue,
		labelPipeline:  shorten(p.Name, 63),
		labelStage:     s.Name,
	}
}

// workerLabels are the labels of every managed object of a stage.
func workerLabels(p *v1alpha1.Pipeline, s v1alpha1.Stage) map[string]string {
	l := workerSelectorLabels(p, s)
	l[labelPartOf] = partOfValue
	l[labelName] = nameValue
	return l
}

// workerGracePeriod is the terminationGracePeriodSeconds of a managed stage's pods: the declared value or 30,
// raised to the stage timeout plus 15 seconds so that a task running to its deadline survives a rollout.
func workerGracePeriod(s v1alpha1.Stage) (int64, error) {
	grace := int64(defaultGracePeriod)
	if s.Worker.TerminationGracePeriodSeconds != nil {
		grace = *s.Worker.TerminationGracePeriodSeconds
	}
	if s.Timeout != "" {
		timeout, err := s.Timeout.Parse()
		if err != nil {
			return 0, fmt.Errorf("pipelines: stage %s timeout: %w", s.Name, err)
		}
		grace = max(grace, int64(math.Ceil(timeout.Seconds()))+timeoutReserve)
	}
	return grace, nil
}

// workerPodTemplate renders the pod of a managed stage. s.Worker must be set.
func workerPodTemplate(p *v1alpha1.Pipeline, s v1alpha1.Stage, ws WorkerSettings) (corev1.PodTemplateSpec, error) {
	grace, err := workerGracePeriod(s)
	if err != nil {
		return corev1.PodTemplateSpec{}, err
	}
	w := s.Worker
	podLabels := map[string]string{}
	for k, v := range w.PodLabels {
		podLabels[k] = v
	}
	for k, v := range workerLabels(p, s) {
		podLabels[k] = v
	}
	capacity := int32(1)
	if w.Capacity != nil && w.Mode != v1alpha1.WorkerModeJob {
		capacity = *w.Capacity
	}
	// Cello's variables come last so that they win over worker.env: a duplicate name resolves to the last entry.
	env := append(append([]corev1.EnvVar{}, w.Env...),
		corev1.EnvVar{Name: "CELLO_ORCHESTRATOR_URL", Value: ws.OrchestratorURL},
		corev1.EnvVar{Name: "CELLO_WORKER_CAPACITY", Value: strconv.Itoa(int(capacity))},
		corev1.EnvVar{Name: "CELLO_TASK_NAME", Value: s.Name},
		// The scope makes the worker claim only this pipeline's tasks.
		corev1.EnvVar{Name: "CELLO_WORKER_NAMESPACE", Value: p.Namespace},
		corev1.EnvVar{Name: "CELLO_WORKER_PIPELINE", Value: p.Name},
		// The SDK needs at least one second to drain; a grace period below 11 seconds leaves it that.
		corev1.EnvVar{Name: "CELLO_WORKER_DRAIN_TIMEOUT_SECONDS", Value: strconv.FormatInt(max(grace-drainReserve, 1), 10)},
		// The SDK reads the token from this file, which the kubelet keeps fresh.
		corev1.EnvVar{Name: "CELLO_TOKEN_FILE", Value: tokenMountPath + "/" + tokenPath},
	)
	container := corev1.Container{
		Name:    "worker",
		Image:   s.Image,
		Command: s.Command,
		Env:     env,
		EnvFrom: w.EnvFrom,
	}
	// /tmp is writable although the root filesystem is read-only by default.
	container.VolumeMounts = []corev1.VolumeMount{
		{Name: tokenVolumeName, MountPath: tokenMountPath, ReadOnly: true},
		{Name: tmpVolumeName, MountPath: "/tmp"},
	}
	container.SecurityContext = defaultWorkerContainerSecurity()
	if w.SecurityContext != nil {
		container.SecurityContext = w.SecurityContext.DeepCopy()
	}
	podSecurity := defaultWorkerPodSecurity()
	if w.PodSecurityContext != nil {
		podSecurity = w.PodSecurityContext.DeepCopy()
	}
	if w.Resources != nil {
		container.Resources = *w.Resources
	}
	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: podLabels, Annotations: w.PodAnnotations},
		Spec: corev1.PodSpec{
			ServiceAccountName:            w.ServiceAccountName,
			ImagePullSecrets:              w.ImagePullSecrets,
			NodeSelector:                  w.NodeSelector,
			Tolerations:                   w.Tolerations,
			TerminationGracePeriodSeconds: &grace,
			SecurityContext:               podSecurity,
			Containers:                    []corev1.Container{container},
			Volumes:                       []corev1.Volume{tokenVolume(ws.TokenAudience), {Name: tmpVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
		},
	}, nil
}

// workerUID is the user and group of managed worker pods, the same as the distroless nonroot images'.
const workerUID int64 = 65532

// defaultWorkerPodSecurity is the pod security context of managed workers unless worker.podSecurityContext replaces it.
func defaultWorkerPodSecurity() *corev1.PodSecurityContext {
	return &corev1.PodSecurityContext{
		RunAsNonRoot:   ptr(true),
		RunAsUser:      ptr(workerUID),
		RunAsGroup:     ptr(workerUID),
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// defaultWorkerContainerSecurity is the container security context of managed workers unless worker.securityContext
// replaces it.
func defaultWorkerContainerSecurity() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr(false),
		ReadOnlyRootFilesystem:   ptr(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
}

// tokenVolume projects a ServiceAccount token of the audience into the pod. The kubelet requests it for the pod's
// ServiceAccount and rotates it, so the orchestrator never creates or reads a Secret.
func tokenVolume(audience string) corev1.Volume {
	expiration := tokenExpirationSeconds
	return corev1.Volume{Name: tokenVolumeName, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
		Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
			Audience: audience, ExpirationSeconds: &expiration, Path: tokenPath,
		}}},
	}}}
}

// templateHash identifies a pod template; the reconciler rewrites a Deployment's template only when it changes.
func templateHash(t corev1.PodTemplateSpec) string {
	b, _ := json.Marshal(t) // a pod template of plain API types always marshals
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:16]
}

// workerDeploymentStages returns the stages the orchestrator runs as Deployments.
func workerDeploymentStages(p *v1alpha1.Pipeline) []v1alpha1.Stage {
	var stages []v1alpha1.Stage
	for _, s := range p.Spec.Stages {
		if s.Worker != nil && s.Worker.Mode != v1alpha1.WorkerModeJob {
			stages = append(stages, s)
		}
	}
	return stages
}

// workerJobStages returns the stages the orchestrator runs as one Job per task.
func workerJobStages(p *v1alpha1.Pipeline) []v1alpha1.Stage {
	var stages []v1alpha1.Stage
	for _, s := range p.Spec.Stages {
		if s.Worker != nil && s.Worker.Mode == v1alpha1.WorkerModeJob {
			stages = append(stages, s)
		}
	}
	return stages
}

// workerJob renders a Job that runs one worker pod of the Job-mode stage s. The pod's worker takes one task and
// exits, so a failed pod is not retried (backoffLimit 0: the task's own retry policy redelivers it) and the finished
// Job is removed after ttl.
func workerJob(p *v1alpha1.Pipeline, s v1alpha1.Stage, ws WorkerSettings, ttl time.Duration) (*batchv1.Job, error) {
	template, err := workerPodTemplate(p, s, ws)
	if err != nil {
		return nil, err
	}
	template.Spec.RestartPolicy = corev1.RestartPolicyNever
	jobLabels := workerLabels(p, s)
	jobLabels[labelMode] = modeJob
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: workerResourceName(p.Name, s.Name) + "-",
			Namespace:    p.Namespace,
			Labels:       jobLabels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            ptr(int32(0)),
			TTLSecondsAfterFinished: ptr(int32(ttl.Seconds())),
			Template:                template,
		},
	}, nil
}
