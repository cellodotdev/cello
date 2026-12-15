package app

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/cellodotdev/cello/internal/audit"
	"github.com/cellodotdev/cello/internal/health"
	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/contract"
	"github.com/cellodotdev/cello/internal/workers"
)

func loadSpec(t *testing.T, path string) *contract.Spec {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := yaml.ToJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := contract.Parse(doc)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

// TestAuthenticationGuardsTheWholeAPI serves the mux as serve wires it: no documented operation answers without
// a credential, and only the probes are open.
func TestAuthenticationGuardsTheWholeAPI(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	mux := http.NewServeMux()
	health.Routes(mux, nil, log)
	pipelines.Routes(mux, pipelines.Deps{Log: log})
	workers.Routes(mux, workers.Deps{Waker: workers.NewWaker(), Log: log})
	audit.Routes(mux, audit.Deps{Log: log})
	verifier := authn.VerifierFunc(func(_ context.Context, token string) (authn.Principal, error) {
		if token == "valid" {
			return authn.Principal{Username: "system:serviceaccount:cello-dev:default", Namespace: "cello-dev", ServiceAccount: "default"}, nil
		}
		return authn.Principal{}, authn.ErrUnauthenticated
	})
	h := authenticate(verifier, log, mux)

	for _, file := range []string{"orchestrator-v1.openapi.yaml", "worker-v1.openapi.yaml"} {
		for _, op := range loadSpec(t, "../../docs/protocol/"+file).Operations() {
			t.Run(op.Pattern(), func(t *testing.T) {
				method, path := contract.SamplePath(op.Pattern())
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, path, nil))

				var body struct{ Code string }
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusUnauthorized || body.Code != authn.CodeUnauthenticated {
					t.Fatalf("without a credential: %d %s, want 401 unauthenticated", rec.Code, rec.Body)
				}
			})
		}
	}

	for _, path := range []string{"/healthz", "/readyz"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s without a credential = %d, want 200", path, rec.Code)
		}
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/tasks", strings.NewReader(`{"name":"extract"}`))
	req.Header.Set("Authorization", "Bearer valid")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"not_found"`) {
		t.Errorf("POST /v1/tasks with a valid token = %d %s, want 404 not_found (bare tasks are off)", rec.Code, rec.Body)
	}
}
