# Make tools resolvable without shell activation of mise.
MISE_PATH := $(shell mise bin-paths 2>/dev/null | paste -sd: -)
export PATH := $(if $(MISE_PATH),$(MISE_PATH):)$(PATH)

# GNU make 3.81 (macOS /usr/bin/make) execs shell-metachar-free recipe lines directly,
# searching the PATH it started with, not the one exported above. `env` does the lookup
# with the exported PATH, so mise tools win over rbenv/nvm shims of the same name.
EXEC := env

KUBE_CONTEXT := kind-cello
KUBECTL := $(EXEC) kubectl --context $(KUBE_CONTEXT)
DEV_DATABASE_URL ?= postgres://cello:cello@localhost:35432/cello?sslmode=disable
DEV_S3_ENDPOINT ?= localhost:39000
DEV_S3_BUCKET ?= cello-payloads
DEV_S3_ACCESS_KEY_ID ?= cello-dev
DEV_S3_SECRET_ACCESS_KEY ?= cello-dev-secret
# CRDs for alerts-test-kind
PROMETHEUS_OPERATOR_VERSION := v0.95.2
GOOSE_VERSION := v3.30.2 # keep equal to go.mod
CONTROLLER_TOOLS_VERSION := v0.23.0
ENVTEST_VERSION := v0.25.3 # keep equal to sigs.k8s.io/controller-runtime in go.mod
ENVTEST_K8S_VERSION := 1.37.0
CONTROLLER_GEN := $(EXEC) go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_TOOLS_VERSION)
SETUP_ENVTEST := $(EXEC) go run sigs.k8s.io/controller-runtime/tools/setup-envtest@$(ENVTEST_VERSION)
export TILT_PORT := 10352
export PROMETHEUS_OPERATOR_VERSION

.DEFAULT_GOAL := help

.PHONY: help bootstrap doctor cluster-up cluster-down deploy dev dev-down check lint test \
	test-integration build fmt generate migrate-new migrate-up migrate-down migrate-status psql \
	web-install web-check workers-check chart-test chart-test-kind alerts-test alerts-test-kind runbooks-check actionlint release-check argocd-test argocd-test-kind \
	conformance conformance-negative protocol-lint protocol-dist test-e2e db-explain test-load test-soak upgrade-rehearsal restore-rehearsal vulncheck web-audit

help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

bootstrap: ## Install tools, create the kind cluster and deploy everything
	scripts/bootstrap.sh

doctor: ## Check the local environment
	scripts/doctor.sh

cluster-up: ## Create the local registry and kind cluster (no-op if they exist)
	scripts/cluster-up.sh

cluster-down: ## Delete the kind cluster, including the database and object store
	kind delete cluster --name cello

deploy: cluster-up ## Build and deploy everything once (Tilt CI mode)
	$(EXEC) tilt ci --timeout 30m

dev: cluster-up ## Start the full dev environment (Tilt)
	$(EXEC) tilt up

dev-down: ## Stop the dev environment (cluster and volumes are kept)
	$(EXEC) tilt down

check: lint test build web-check workers-check protocol-lint chart-test alerts-test runbooks-check actionlint ## Lint, test and build everything

lint: ## Lint the Go code
	golangci-lint run ./...

generate: ## Regenerate deepcopy code, CRDs and RBAC from api/ types and kubebuilder markers
	$(CONTROLLER_GEN) object paths=./api/...
	$(CONTROLLER_GEN) crd rbac:roleName=orchestrator paths="{./api/...,./internal/...}" output:crd:artifacts:config=deploy/k8s/crds output:rbac:artifacts:config=charts/cello/files
	cp deploy/k8s/crds/cello.dev_pipelines.yaml charts/cello/files/crds/cello.dev_pipelines.yaml

test: ## Run Go tests (controller tests run against envtest)
	KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(CURDIR)/.build/envtest -p path)" go test -race ./...

test-integration: ## Run Postgres and object storage integration tests against the dev database and RustFS
	DATABASE_URL='$(DEV_DATABASE_URL)' S3_ENDPOINT='$(DEV_S3_ENDPOINT)' S3_BUCKET='$(DEV_S3_BUCKET)' S3_ACCESS_KEY_ID='$(DEV_S3_ACCESS_KEY_ID)' \
		S3_SECRET_ACCESS_KEY='$(DEV_S3_SECRET_ACCESS_KEY)' S3_USE_TLS=false \
		go test -race -p 1 -tags integration ./internal/app/... ./internal/audit/... ./internal/pipelines/... ./internal/platform/database/... ./internal/platform/objectstore/... ./internal/workers/...

test-e2e: ## Run the end-to-end tests on a throwaway kind cluster (needs Docker; E2E_KEEP=1 reuses it)
	E2E_RUN='$(E2E_RUN)' E2E_SKIP='$(E2E_SKIP)' E2E_KEEP='$(E2E_KEEP)' scripts/e2e.sh

db-explain: ## Capture EXPLAIN (ANALYZE, BUFFERS) of every store query at ~1M tasks into docs/performance.md (needs Docker)
	scripts/db-explain.sh

test-load: ## Measure the engine and the task queue under load against a throwaway Postgres (needs Docker; results: docs/performance.md)
	scripts/load.sh load

test-soak: ## Run the 24 hour soak against the dedicated database in DATABASE_URL (staging)
	scripts/load.sh soak

upgrade-rehearsal: ## Upgrade the previous release to this checkout on a throwaway kind cluster (needs Docker; log in .build/rehearsal)
	scripts/upgrade-rehearsal.sh

restore-rehearsal: ## Restore a Postgres backup under a running pipeline on a throwaway kind cluster (needs Docker; log in .build/rehearsal)
	scripts/restore-rehearsal.sh

build: ## Build the Go code
	go build ./...

web-install: ## Install JS dependencies (dashboard and workers)
	$(EXEC) pnpm install --frozen-lockfile

web-check: web-install ## Lint, test and build the dashboard
	$(EXEC) pnpm --dir web/dashboard lint
	$(EXEC) pnpm --dir web/dashboard test
	$(EXEC) pnpm --dir web/dashboard build

workers-check: web-install ## Typecheck the TypeScript sample workers
	$(EXEC) pnpm --filter "./examples/workers/*" run typecheck

web-audit: web-install ## Audit the JS workspace dependencies
	$(EXEC) pnpm audit

vulncheck: ## Report reachable Go vulnerabilities
	$(EXEC) go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...

protocol-lint: web-install ## Lint the OpenAPI files
	$(EXEC) pnpm exec redocly lint docs/protocol/worker-v1.openapi.yaml docs/protocol/orchestrator-v1.openapi.yaml

protocol-dist: ## Collect the protocol files of a release in .build/protocol: make protocol-dist version=<semver>
	@test -n "$(version)" || { echo "usage: make protocol-dist version=<semver>" >&2; exit 1; }
	scripts/protocol-dist.sh $(version)

fmt: ## Format Go sources
	golangci-lint fmt

migrate-new: ## Create a migration: make migrate-new name=<snake_case>
	@test -n "$(name)" || { echo "usage: make migrate-new name=<snake_case>" >&2; exit 1; }
	go run github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION) -dir migrations create $(name) sql

migrate-up: ## Apply all pending migrations to the dev database
	DATABASE_URL='$(DEV_DATABASE_URL)' go run ./cmd/orchestrator migrate up

migrate-down: ## Roll back one migration on the dev database
	DATABASE_URL='$(DEV_DATABASE_URL)' go run ./cmd/orchestrator migrate down

migrate-status: ## Show migration status of the dev database
	DATABASE_URL='$(DEV_DATABASE_URL)' go run ./cmd/orchestrator migrate status

psql: ## Open psql in the dev Postgres
	$(KUBECTL) -n cello exec -it statefulset/postgres -- psql -U cello -d cello

chart-test: ## Lint the Helm chart and validate what it renders
	scripts/chart-test.sh

alerts-test: ## Check and unit test the alert rules the chart renders
	scripts/alerts-test.sh

actionlint: ## Lint the GitHub workflows
	$(EXEC) actionlint

release-check: ## Check that the repository is ready to be tagged (version=<semver>)
	scripts/release-check.sh $(version)

argocd-test: ## Check the Argo CD health customization against sample Pipelines
	scripts/argocd-health-test.sh

argocd-test-kind: ## Sync the chart with Argo CD on a throwaway kind cluster (needs Docker and the branch pushed)
	scripts/argocd-kind-test.sh

chart-test-kind: ## Install the chart on a throwaway kind cluster and check migrations (needs Docker)
	scripts/chart-kind-test.sh

alerts-test-kind: ## Apply the rendered monitoring objects to a throwaway kind cluster
	scripts/alerts-kind-test.sh

runbooks-check: ## Check that every rendered alert has a complete runbook
	scripts/check-runbooks.sh

conformance: ## Run the protocol conformance suite against the SDK-based workers (needs Docker)
	scripts/conformance.sh reference

conformance-negative: ## Check that the conformance suite fails each fault fixture (needs Docker)
	scripts/conformance.sh negative
