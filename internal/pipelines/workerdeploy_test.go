package pipelines

import (
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
)

func TestWorkerPodSecurity(t *testing.T) {
	root := &corev1.PodSecurityContext{RunAsUser: ptr(int64(0))}
	writable := &corev1.SecurityContext{ReadOnlyRootFilesystem: ptr(false)}
	tests := []struct {
		name          string
		podSecurity   *corev1.PodSecurityContext
		security      *corev1.SecurityContext
		wantPod       *corev1.PodSecurityContext
		wantContainer *corev1.SecurityContext
	}{
		{name: "hardened by default", wantPod: defaultWorkerPodSecurity(), wantContainer: defaultWorkerContainerSecurity()},
		{name: "pod override replaces, not merges", podSecurity: root, wantPod: root, wantContainer: defaultWorkerContainerSecurity()},
		{name: "container override replaces, not merges", security: writable, wantPod: defaultWorkerPodSecurity(), wantContainer: writable},
		{name: "both overridden", podSecurity: root, security: writable, wantPod: root, wantContainer: writable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stage := workerStage("fetch", "example/fetch:1", 1, 2)
			stage.Worker.PodSecurityContext, stage.Worker.SecurityContext = tt.podSecurity, tt.security
			p := newPipeline("wd-security", stage)

			dep, err := workerPodTemplate(p, stage, testWorkerSettings())
			if err != nil {
				t.Fatal(err)
			}
			job, err := workerJob(p, stage, testWorkerSettings(), time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			for name, template := range map[string]corev1.PodTemplateSpec{"deployment": dep, "job": job.Spec.Template} {
				if !reflect.DeepEqual(template.Spec.SecurityContext, tt.wantPod) {
					t.Errorf("%s pod security context = %+v, want %+v", name, template.Spec.SecurityContext, tt.wantPod)
				}
				c := template.Spec.Containers[0]
				if !reflect.DeepEqual(c.SecurityContext, tt.wantContainer) {
					t.Errorf("%s container security context = %+v, want %+v", name, c.SecurityContext, tt.wantContainer)
				}
			}
		})
	}
}

func TestWorkerPodDefaultsAreHardenedAndKeepTmpWritable(t *testing.T) {
	stage := workerStage("fetch", "example/fetch:1", 1, 2)
	template, err := workerPodTemplate(newPipeline("wd-defaults", stage), stage, testWorkerSettings())
	if err != nil {
		t.Fatal(err)
	}
	pod := template.Spec.SecurityContext
	if pod.RunAsNonRoot == nil || !*pod.RunAsNonRoot || *pod.RunAsUser != 65532 || *pod.RunAsGroup != 65532 || pod.SeccompProfile == nil || pod.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("pod security context = %+v, want non-root as 65532:65532 with the RuntimeDefault seccomp profile", pod)
	}
	c := template.Spec.Containers[0]
	if sc := c.SecurityContext; *sc.AllowPrivilegeEscalation || !*sc.ReadOnlyRootFilesystem || len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" {
		t.Errorf("container security context = %+v, want no escalation, a read-only root filesystem and ALL capabilities dropped", sc)
	}
	var tmp *corev1.VolumeMount
	for i := range c.VolumeMounts {
		if c.VolumeMounts[i].MountPath == "/tmp" {
			tmp = &c.VolumeMounts[i]
		}
	}
	if tmp == nil || tmp.ReadOnly {
		t.Fatalf("volume mounts = %+v, want a writable /tmp", c.VolumeMounts)
	}
	found := false
	for _, v := range template.Spec.Volumes {
		found = found || (v.Name == tmp.Name && v.EmptyDir != nil)
	}
	if !found {
		t.Errorf("volumes = %+v, want an emptyDir named %s", template.Spec.Volumes, tmp.Name)
	}
}
