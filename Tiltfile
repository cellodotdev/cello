allow_k8s_contexts('kind-cello')
load('ext://restart_process', 'docker_build_with_restart')

DEV_DB = 'postgres://cello:cello@localhost:35432/cello?sslmode=disable'

k8s_yaml(kustomize('deploy/k8s/dev'))
# The orchestrator comes from the Helm chart, like in every consumer install. The chart's migration hook is off in dev:
# the `migrate` resource below applies migrations from the host whenever `migrations` changes, faster than a Job.
watch_file('deploy/k8s/dev/orchestrator-values.yaml')
k8s_yaml(helm('charts/cello', name='cello', namespace='cello', values=['deploy/k8s/dev/orchestrator-values.yaml']))
k8s_yaml(kustomize('deploy/k8s/examples'))
# Tilt rewrites stage images in Pipeline resources to the images it built.
k8s_kind('Pipeline', image_json_path='{.spec.stages[*].image}', pod_readiness='ignore')

# infra
k8s_resource('postgres', port_forwards=['35432:5432'], labels=['infra'])
k8s_resource('rustfs', port_forwards=['39000:9000', '39001:9001'], labels=['infra'])
k8s_resource('rustfs-init', resource_deps=['rustfs'], labels=['infra'])

# observability
# The alert rules come from the Helm chart, rendered with the dev values into the ConfigMap prometheus-rules.
watch_file('charts/cello')
watch_file('deploy/k8s/dev/alerts-values.yaml')
k8s_yaml(local('scripts/dev-alert-rules.sh', quiet=True))
# The dashboards come from the chart as well, rendered into the ConfigMap grafana-dashboards.
k8s_yaml(local('scripts/dev-dashboards.sh', quiet=True))
k8s_resource('prometheus', objects=['prometheus-rules:configmap:observability'], port_forwards=['39090:9090'], labels=['observability'])
k8s_resource('alertmanager', port_forwards=['39093:9093'], labels=['observability'])
k8s_resource('kube-state-metrics', labels=['observability'])
k8s_resource('loki', port_forwards=['33100:3100'], labels=['observability'])
k8s_resource('tempo', port_forwards=['33200:3200'], labels=['observability'])
k8s_resource('alloy', resource_deps=['loki'], labels=['observability'])
k8s_resource('grafana', objects=['grafana-dashboards:configmap:observability'], port_forwards=['33000:3000'], labels=['observability'])

# controller: codegen -> CRDs -> host-compiled binary synced into the container (no image rebuild)
local_resource('codegen', cmd='make generate',
    deps=['api', 'internal/pipelines/controller.go', 'internal/app/tokenreview.go'], ignore=['api/**/zz_generated.deepcopy.go'],
    labels=['controller'])
k8s_resource(new_name='crds', objects=['pipelines.cello.dev:customresourcedefinition'],
    resource_deps=['codegen'], labels=['controller'])
local_resource('migrate', cmd='go run ./cmd/orchestrator migrate up', env={'DATABASE_URL': DEV_DB},
    deps=['migrations'], resource_deps=['postgres'], labels=['controller'])
local_resource('orchestrator-compile',
    cmd='CGO_ENABLED=0 GOOS=linux GOARCH=$(go env GOARCH) go build -o .build/orchestrator ./cmd/orchestrator',
    deps=['cmd', 'internal', 'api', 'migrations', 'go.mod', 'go.sum'], ignore=['**/*_test.go'],
    resource_deps=['codegen'], labels=['controller'])
docker_build_with_restart('cello-orchestrator', '.', dockerfile='deploy/docker/orchestrator.dev.Dockerfile',
    entrypoint=['/app/orchestrator'], only=['.build/orchestrator'],
    live_update=[sync('.build/orchestrator', '/app/orchestrator')])
k8s_resource('orchestrator', port_forwards=['38080:8080', '38082:8082'],
    resource_deps=['orchestrator-compile', 'migrate', 'crds', 'rustfs-init'], labels=['controller'])

# workers: production-style images, rebuilt and pushed to the local registry on change
docker_build('cello-worker-hello-go', '.', dockerfile='examples/workers/hello-go/Dockerfile',
    only=['go.mod', 'go.sum', 'examples/workers/hello-go'])
docker_build('cello-worker-hello-ts', 'examples/workers/hello-ts',
    dockerfile='examples/workers/hello-ts/Dockerfile', only=['package.json', 'src'])
docker_build('cello-worker-product-discovery', '.', dockerfile='examples/workers/product-discovery/Dockerfile',
    only=['go.mod', 'go.sum', 'examples/workers/product-discovery'])
docker_build('cello-worker-email', '.', dockerfile='examples/workers/email/Dockerfile',
    only=['go.mod', 'go.sum', 'examples/workers/email'])
# The orchestrator runs the workers of the example pipelines (stage `worker` blocks); no worker manifests here.
k8s_resource('hello', new_name='pipeline-hello', resource_deps=['orchestrator'], labels=['workers'])
# Starts a run of the hello pipeline (again after each rebuild of its workers): extract runs on a managed
# Deployment, enrich on a managed Job.
local_resource('run-hello',
    cmd="TOKEN=$(kubectl --context kind-cello -n cello-dev create token default --audience cello) && " +
        "curl -fsS --retry 10 --retry-connrefused --retry-delay 1 -X POST -H 'Content-Type: application/json' " +
        "-H \"Authorization: Bearer $TOKEN\" -d '{\"input\":{\"who\":\"cello\"}}' http://localhost:38080/v1/pipelines/cello-dev/hello/runs",
    deps=['examples/workers/hello-go', 'examples/workers/hello-ts/src'], resource_deps=['pipeline-hello'], labels=['workers'])
k8s_resource('product-discovery', new_name='pipeline-product-discovery', resource_deps=['orchestrator'], labels=['workers'])
k8s_resource('customer-email', new_name='pipeline-customer-email', resource_deps=['orchestrator'], labels=['workers'])

# dashboard: Vite on the host; its proxy reaches the orchestrator port-forward (38080)
local_resource('dashboard',
    cmd='pnpm install --frozen-lockfile',
    deps=['package.json', 'pnpm-lock.yaml', 'web/dashboard/package.json'],
    serve_cmd='CELLO_DEV_TOKEN="$(kubectl --context kind-cello -n cello-dev create token developer --audience cello --duration 24h)" pnpm --dir web/dashboard dev',
    resource_deps=['orchestrator'],
    links=['http://localhost:35173'],
    labels=['web'])
