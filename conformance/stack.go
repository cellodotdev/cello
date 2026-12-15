package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

const (
	conformanceNamespace = "conformance"
	orchestratorURL      = "http://orchestrator:8080"
	proxyAddr            = ":8080"
	apiServerPort        = "6443"
	databaseURL          = "postgres://cello:cello@postgres:5432/cello?sslmode=disable" //nolint:gosec // throwaway database of the suite
	bootTimeout          = 60 * time.Second
)

// env is what a scenario sees: the orchestrator API, the fault proxy and the worker image under test.
type env struct {
	docker       docker
	network      string
	workerImage  string
	workerEnv    []string
	workerToken  string // CELLO_TOKEN of the worker under test; the runner's own token is orch.token
	workerName   string // container name of the worker under test
	orchestrator string // container name of the orchestrator
	orch         *client
	proxy        *proxy
	workerLogs   string // the worker's last log lines, kept when a scenario fails
}

// stack is the set of resources one runner invocation creates. close removes all of them.
type stack struct {
	docker     docker
	id         string
	network    string
	hostname   string
	progress   io.Writer
	containers []string
	attached   bool
	testEnv    *envtest.Environment
	tmpDir     string
	proxySrv   *http.Server
}

// bootStack starts the stack described in docs/adr/0011-protocol-conformance-suite.md: Postgres, an envtest
// control plane, the orchestrator and the fault proxy, all on one Docker network. The returned close function
// is valid even when err is not nil, because some resources may already exist.
func bootStack(ctx context.Context, cfg config, progress io.Writer) (*env, func(), error) {
	id := make([]byte, 4)
	if _, err := rand.Read(id); err != nil {
		return nil, func() {}, fmt.Errorf("random id: %w", err)
	}
	s := &stack{id: hex.EncodeToString(id), progress: progress}
	s.network = "cello-conformance-" + s.id
	e, err := s.boot(ctx, cfg)
	return e, s.close, err
}

func (s *stack) name(role string) string {
	return "cello-conformance-" + s.id + "-" + role
}

func (s *stack) step(format string, args ...any) {
	fmt.Fprintf(s.progress, "conformance: "+format+"\n", args...)
}

func (s *stack) boot(ctx context.Context, cfg config) (*env, error) {
	e := &env{docker: s.docker, network: s.network, workerImage: cfg.workerImage, workerEnv: cfg.workerEnv,
		workerName: s.name("worker"), orchestrator: s.name("orchestrator"), orch: newClient(orchestratorURL)}
	s.containers = append(s.containers, e.workerName) // a scenario creates it; interrupted, close still removes it

	if err := s.attachNetwork(ctx); err != nil {
		return nil, err
	}
	if err := s.startPostgres(ctx, cfg.postgresImage); err != nil {
		return nil, err
	}
	if _, err := s.docker.run(ctx, "run", "--rm", "--network", s.network, "-e", "DATABASE_URL="+databaseURL, cfg.orchestratorImage, "migrate", "up"); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	restCfg, err := s.startControlPlane()
	if err != nil {
		return nil, err
	}
	if err := s.createPipelines(ctx, restCfg); err != nil {
		return nil, err
	}
	token, err := s.mintToken(ctx, restCfg)
	if err != nil {
		return nil, err
	}
	// The runner and the worker share one ServiceAccount token: cleanup deregisters workers through the runner,
	// and a session registered with an unbound token is bound to its ServiceAccount (ADR-0014).
	e.orch.token, e.workerToken = token, token
	if err := s.startOrchestrator(ctx, cfg.orchestratorImage, restCfg, e.orch); err != nil {
		return nil, err
	}
	upstream, _ := url.Parse(orchestratorURL)
	e.proxy = newProxy(upstream)
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", proxyAddr, err)
	}
	s.proxySrv = &http.Server{Handler: e.proxy, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = s.proxySrv.Serve(ln) }()
	return e, nil
}

// attachNetwork creates the network and connects this container to it under the alias "conformance".
func (s *stack) attachNetwork(ctx context.Context) error {
	var err error
	if s.hostname, err = os.Hostname(); err != nil {
		return fmt.Errorf("hostname: %w", err)
	}
	s.step("creating network %s", s.network)
	if _, err := s.docker.run(ctx, "network", "create", s.network); err != nil {
		return err
	}
	if _, err := s.docker.run(ctx, "network", "connect", "--alias", "conformance", s.network, s.hostname); err != nil {
		return fmt.Errorf("cannot attach this container to the network: run the image with the Docker socket mounted and without --hostname or --network host: %w", err)
	}
	s.attached = true
	return nil
}

func (s *stack) startPostgres(ctx context.Context, image string) error {
	s.step("starting postgres")
	name := s.name("postgres")
	s.containers = append(s.containers, name)
	if _, err := s.docker.run(ctx, "run", "-d", "--name", name, "--network", s.network, "--network-alias", "postgres",
		"-e", "POSTGRES_USER=cello", "-e", "POSTGRES_PASSWORD=cello", "-e", "POSTGRES_DB=cello", image); err != nil {
		return err
	}
	// -h makes pg_isready use TCP: the image's init phase runs a server that only listens on a socket.
	return wait(ctx, bootTimeout, "postgres to accept connections", func() (string, error) {
		if _, err := s.docker.run(ctx, "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "cello", "-d", "cello"); err != nil {
			return "not ready", nil
		}
		return "", nil
	})
}

// startControlPlane runs kube-apiserver and etcd (envtest) and makes the API server reachable from the
// orchestrator container through the "conformance" alias.
func (s *stack) startControlPlane() (*rest.Config, error) {
	s.step("starting kube-apiserver and etcd")
	s.testEnv = &envtest.Environment{
		CRDDirectoryPaths:        []string{"/crds"},
		ErrorIfCRDPathMissing:    true,
		ControlPlaneStartTimeout: bootTimeout,
	}
	api := s.testEnv.ControlPlane.GetAPIServer()
	api.Address = "0.0.0.0"
	api.Port = apiServerPort
	cfg, err := s.testEnv.Start()
	if err != nil {
		return nil, fmt.Errorf("start control plane: %w", err)
	}
	return cfg, nil
}

func (s *stack) createPipelines(ctx context.Context, cfg *rest.Config) error {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return fmt.Errorf("scheme: %w", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("scheme: %w", err)
	}
	k8s, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("kubernetes client: %w", err)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: conformanceNamespace}}
	if err := k8s.Create(ctx, ns); err != nil {
		return fmt.Errorf("create namespace: %w", err)
	}
	for name, stage := range conformancePipelines() {
		p := &v1alpha1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: conformanceNamespace},
			Spec:       v1alpha1.PipelineSpec{Stages: []v1alpha1.Stage{stage}},
		}
		if err := k8s.Create(ctx, p); err != nil {
			return fmt.Errorf("create pipeline %s: %w", name, err)
		}
	}
	return nil
}

// mintToken creates the ServiceAccount of the suite and returns a token of it for the orchestrator's audience.
// The control plane has no controller manager, so no ServiceAccount exists until this creates one.
func (s *stack) mintToken(ctx context.Context, cfg *rest.Config) (string, error) {
	s.step("minting a ServiceAccount token")
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return "", fmt.Errorf("kubernetes client: %w", err)
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "conformance", Namespace: conformanceNamespace}}
	if _, err := cs.CoreV1().ServiceAccounts(conformanceNamespace).Create(ctx, sa, metav1.CreateOptions{}); err != nil {
		return "", fmt.Errorf("create service account: %w", err)
	}
	expiry := int64(6 * 60 * 60)
	req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{"cello"}, ExpirationSeconds: &expiry}}
	resp, err := cs.CoreV1().ServiceAccounts(conformanceNamespace).CreateToken(ctx, "conformance", req, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("create service account token: %w", err)
	}
	return resp.Status.Token, nil
}

// conformancePipelines are the pipelines the scenarios trigger, with their one stage each.
func conformancePipelines() map[string]v1alpha1.Stage {
	const image = "conformance" // no pod runs: workers register by task name
	return map[string]v1alpha1.Stage{
		"conformance-sleep":   {Name: "sleep", Image: image},
		"conformance-timeout": {Name: "sleep", Image: image, Timeout: "2s"},
		"conformance-flaky":   {Name: "flaky", Image: image, Retry: &v1alpha1.Retry{MaxAttempts: 2}},
		"conformance-fatal":   {Name: "fatal", Image: image, Retry: &v1alpha1.Retry{MaxAttempts: 3}},
	}
}

func (s *stack) startOrchestrator(ctx context.Context, image string, cfg *rest.Config, orch *client) error {
	s.step("starting orchestrator")
	dir, err := os.MkdirTemp("", "cello-conformance-")
	if err != nil {
		return fmt.Errorf("temp dir: %w", err)
	}
	s.tmpDir = dir
	kubeconfig := filepath.Join(dir, "kubeconfig")
	if err := writeKubeconfig(kubeconfig, cfg); err != nil {
		return err
	}

	name := s.name("orchestrator")
	s.containers = append(s.containers, name)
	if _, err := s.docker.run(ctx, "create", "--name", name, "--network", s.network, "--network-alias", "orchestrator",
		"-e", "DATABASE_URL="+databaseURL, "-e", "KUBECONFIG=/kubeconfig", "-e", "DEV_BARE_TASKS=true",
		// One orchestrator runs outside a cluster, so there is no namespace for a Lease.
		"-e", "LEADER_ELECTION=false",
		// The conformance workers register unscoped and queue bare tasks, which needs the cluster-wide grant.
		"-e", "AUTH_CLUSTER_PRINCIPALS="+conformanceNamespace+"/conformance",
		// The conformance client reads task outputs through GET /v1/tasks/{taskId}.
		"-e", "AUTH_PAYLOAD_PRINCIPALS="+conformanceNamespace+"/conformance",
		"-e", "WORKER_HEARTBEAT_INTERVAL=1s", "-e", "WORKER_TIMEOUT=4s", "-e", "POLL_TIMEOUT=2s",
		"-e", "SWEEP_INTERVAL=500ms", "-e", "ENGINE_INTERVAL=200ms", "-e", "POLL_RECHECK_INTERVAL=500ms", image); err != nil {
		return err
	}
	if _, err := s.docker.run(ctx, "cp", kubeconfig, name+":/kubeconfig"); err != nil {
		return err
	}
	if _, err := s.docker.run(ctx, "start", name); err != nil {
		return err
	}
	if err := wait(ctx, bootTimeout, "the orchestrator to be ready", func() (string, error) {
		if !orch.ready(ctx, "/readyz") {
			return "GET /readyz is not 200", nil
		}
		return "", nil
	}); err != nil {
		return err
	}
	for pipeline := range conformancePipelines() {
		path := "/v1/pipelines/" + conformanceNamespace + "/" + pipeline
		if err := wait(ctx, bootTimeout, "pipeline "+pipeline+" to be recorded", func() (string, error) {
			if !orch.ready(ctx, path) {
				return "GET " + path + " is not 200", nil
			}
			return "", nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// writeKubeconfig writes the file that points the orchestrator at the envtest API server through the
// "conformance" alias. The serving certificate names localhost, hence tls-server-name.
func writeKubeconfig(path string, cfg *rest.Config) error {
	kc := clientcmdapi.NewConfig()
	kc.Clusters["envtest"] = &clientcmdapi.Cluster{
		Server:                   "https://conformance:" + apiServerPort,
		CertificateAuthorityData: cfg.CAData,
		TLSServerName:            "localhost",
	}
	kc.AuthInfos["admin"] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData}
	kc.Contexts["envtest"] = &clientcmdapi.Context{Cluster: "envtest", AuthInfo: "admin"}
	kc.CurrentContext = "envtest"
	if err := clientcmd.WriteToFile(*kc, path); err != nil {
		return fmt.Errorf("write kubeconfig: %w", err)
	}
	// The orchestrator runs as another user than this process.
	if err := os.Chmod(path, 0o644); err != nil { //nolint:gosec // the file holds the throwaway credentials of an in-memory control plane
		return fmt.Errorf("chmod kubeconfig: %w", err)
	}
	return nil
}

// close removes every container and the network the stack created, and stops the control plane.
func (s *stack) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var errs []error
	if s.proxySrv != nil {
		errs = append(errs, s.proxySrv.Close())
	}
	for i := len(s.containers) - 1; i >= 0; i-- {
		if _, err := s.docker.run(ctx, "rm", "-f", s.containers[i]); err != nil && !isMissing(err) {
			errs = append(errs, err)
		}
	}
	if s.attached {
		if _, err := s.docker.run(ctx, "network", "disconnect", "-f", s.network, s.hostname); err != nil {
			errs = append(errs, err)
		}
	}
	if _, err := s.docker.run(ctx, "network", "inspect", s.network); err == nil {
		if _, err := s.docker.run(ctx, "network", "rm", s.network); err != nil {
			errs = append(errs, err)
		}
	}
	if s.testEnv != nil {
		errs = append(errs, s.testEnv.Stop())
	}
	if s.tmpDir != "" {
		errs = append(errs, os.RemoveAll(s.tmpDir))
	}
	if err := errors.Join(errs...); err != nil {
		fmt.Fprintf(s.progress, "conformance: teardown: %v\n", err)
	}
}

func isMissing(err error) bool {
	return err != nil && strings.Contains(err.Error(), "No such container")
}
