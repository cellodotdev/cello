package audit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"

	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/contract"
)

func testVerifier() authn.Verifier {
	return authn.VerifierFunc(func(_ context.Context, token string) (authn.Principal, error) {
		switch token {
		case "sa":
			return admin, nil
		case "team":
			return teamA, nil
		case "user":
			return authn.Principal{Username: "alice"}, nil
		}
		return authn.Principal{}, authn.ErrUnauthenticated
	})
}

// TestContract serves the documented responses of GET /v1/audit through the real route and checks them against
// orchestrator-v1.openapi.yaml (ADR-0010).
func TestContract(t *testing.T) {
	raw, err := os.ReadFile("../../docs/protocol/orchestrator-v1.openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	doc, err := yaml.ToJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	full, err := contract.Parse(doc)
	if err != nil {
		t.Fatal(err)
	}
	spec := full.Subset(func(op contract.Operation) bool { return strings.HasPrefix(op.Path, "/v1/audit") })
	var patterns []string
	for _, r := range routes(Deps{}) {
		patterns = append(patterns, r.pattern)
	}
	suite := contract.NewSuite(t, spec, patterns)

	tests := []struct {
		name  string
		f     *fakeLister
		token string
		path  string
		want  int
	}{
		{name: "list", f: &fakeLister{records: records()}, token: "sa", path: "/v1/audit", want: 200},
		{name: "list with a next page", f: &fakeLister{records: records()}, token: "sa", path: "/v1/audit?limit=2", want: 200},
		{name: "list narrowed to a namespace", f: &fakeLister{records: records()}, token: "team", path: "/v1/audit?namespace=team-a", want: 200},
		{name: "list outside the grant", f: &fakeLister{records: records()}, token: "team", path: "/v1/audit?namespace=team-b", want: 200},
		{name: "bad limit", f: &fakeLister{}, token: "sa", path: "/v1/audit?limit=0", want: 400},
		{name: "bad cursor", f: &fakeLister{}, token: "sa", path: "/v1/audit?cursor=***", want: 400},
		{name: "list fails", f: &fakeLister{err: errors.New("db down")}, token: "sa", path: "/v1/audit", want: 500},
		{name: "list fails while the database is unavailable", token: "sa", path: "/v1/audit", want: 503,
			f: &fakeLister{err: fmt.Errorf("db: %w", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED})}},
		{name: "not a ServiceAccount", f: &fakeLister{}, token: "user", path: "/v1/audit", want: 403},
		{name: "invalid token", f: &fakeLister{}, token: "nope", path: "/v1/audit", want: 401},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			Routes(mux, Deps{Records: tt.f, Log: slog.New(slog.DiscardHandler)})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil)
			req.Header.Set("Authorization", "Bearer "+tt.token)
			if rec := suite.Serve(t, authn.Middleware(testVerifier(), slog.New(slog.DiscardHandler), mux), req); rec.Code != tt.want {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.want, rec.Body)
			}
		})
	}
	for _, op := range spec.Operations() {
		if !slices.Equal(op.Security, []string{"serviceAccountToken"}) {
			t.Errorf("%s security = %v, want [serviceAccountToken]", op.Pattern(), op.Security)
		}
	}
	suite.Finish(t)
}
