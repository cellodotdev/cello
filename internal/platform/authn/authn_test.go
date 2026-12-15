package authn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

var serviceAccount = Principal{Username: "system:serviceaccount:ns:sa", Namespace: "ns", ServiceAccount: "sa"}

func verifier(t *testing.T) Verifier {
	t.Helper()
	return VerifierFunc(func(_ context.Context, token string) (Principal, error) {
		switch token {
		case "sa":
			return serviceAccount, nil
		case "user":
			return Principal{Username: "alice"}, nil
		case "broken":
			return Principal{}, errors.New("api server down")
		}
		return Principal{}, ErrUnauthenticated
	})
}

type errorResponse struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

func TestMiddleware(t *testing.T) {
	var seen Principal
	var sawPrincipal bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/things/{id}", func(w http.ResponseWriter, r *http.Request) {
		seen, sawPrincipal = PrincipalFrom(r.Context())
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	h := Middleware(verifier(t), slog.New(slog.DiscardHandler), mux, "/healthz")

	tests := []struct {
		name       string
		path       string
		header     string
		wantStatus int
		wantCode   string
	}{
		{name: "missing header", path: "/v1/things/1", wantStatus: 401, wantCode: "unauthenticated"},
		{name: "wrong scheme", path: "/v1/things/1", header: "Basic x", wantStatus: 401, wantCode: "unauthenticated"},
		{name: "empty token", path: "/v1/things/1", header: "Bearer ", wantStatus: 401, wantCode: "unauthenticated"},
		{name: "token with a space", path: "/v1/things/1", header: "Bearer a b", wantStatus: 401, wantCode: "unauthenticated"},
		{name: "invalid token", path: "/v1/things/1", header: "Bearer nope", wantStatus: 401, wantCode: "unauthenticated"},
		{name: "user that is not a ServiceAccount", path: "/v1/things/1", header: "Bearer user", wantStatus: 403, wantCode: "forbidden"},
		{name: "verifier error", path: "/v1/things/1", header: "Bearer broken", wantStatus: 500, wantCode: "internal"},
		{name: "scheme is case-insensitive", path: "/v1/things/1", header: "bearer sa", wantStatus: 204},
		{name: "accepted", path: "/v1/things/1", header: "Bearer sa", wantStatus: 204},
		{name: "open path without credentials", path: "/healthz", wantStatus: 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seen, sawPrincipal = Principal{}, false
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil)
			if tt.header != "" {
				req.Header.Set("Authorization", tt.header)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (%s)", rec.Code, tt.wantStatus, rec.Body)
			}
			if tt.wantCode != "" {
				var body errorResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.Code != tt.wantCode {
					t.Errorf("body = %s, want code %q", rec.Body, tt.wantCode)
				}
			}
			if challenge := rec.Header().Get("WWW-Authenticate"); (tt.wantStatus == 401) != (challenge == "Bearer") {
				t.Errorf("WWW-Authenticate = %q for status %d", challenge, tt.wantStatus)
			}
			if tt.name == "accepted" && (!sawPrincipal || seen != serviceAccount) {
				t.Errorf("handler principal = %+v (present %v), want %+v", seen, sawPrincipal, serviceAccount)
			}
			if tt.path != "/healthz" && req.Pattern != "GET /v1/things/{id}" {
				t.Errorf("outer request Pattern = %q, want the route pattern", req.Pattern)
			}
		})
	}
}

func TestMiddlewareNeverLogsTheToken(t *testing.T) {
	const token = "eyJhbGciOi.secret.sig" //nolint:gosec // a fake token whose text must never reach the logs or errors
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	v := VerifierFunc(func(context.Context, string) (Principal, error) { return Principal{}, errors.New("review failed") })
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/things", func(http.ResponseWriter, *http.Request) {})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/things", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	Middleware(v, log, mux).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if logs.Len() == 0 {
		t.Fatal("verifier error was not logged")
	}
	if strings.Contains(logs.String(), "secret") || strings.Contains(logs.String(), "eyJhbGciOi") {
		t.Errorf("log output contains the token: %s", logs.String())
	}
}

func TestPrincipalPermits(t *testing.T) {
	tests := []struct {
		name      string
		principal Principal
		namespace string
		want      bool
	}{
		{name: "own namespace", principal: serviceAccount, namespace: "ns", want: true},
		{name: "other namespace", principal: serviceAccount, namespace: "other", want: false},
		{name: "no namespace needs a cluster-wide grant", principal: serviceAccount, namespace: "", want: false},
		{name: "cluster-wide, other namespace", principal: Principal{Namespace: "ns", ServiceAccount: "sa", ClusterWide: true}, namespace: "other", want: true},
		{name: "cluster-wide, no namespace", principal: Principal{Namespace: "ns", ServiceAccount: "sa", ClusterWide: true}, namespace: "", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.principal.Permits(tt.namespace); got != tt.want {
				t.Errorf("Permits(%q) = %v, want %v", tt.namespace, got, tt.want)
			}
		})
	}
}

func TestPrincipalListNamespace(t *testing.T) {
	wide := Principal{Namespace: "ns", ServiceAccount: "sa", ClusterWide: true}
	tests := []struct {
		name      string
		principal Principal
		requested string
		wantNS    string
		wantOK    bool
	}{
		{name: "no preference narrows to the own namespace", principal: serviceAccount, requested: "", wantNS: "ns", wantOK: true},
		{name: "own namespace", principal: serviceAccount, requested: "ns", wantNS: "ns", wantOK: true},
		{name: "other namespace is an empty list", principal: serviceAccount, requested: "other", wantNS: "", wantOK: false},
		{name: "cluster-wide, no preference lists all", principal: wide, requested: "", wantNS: "", wantOK: true},
		{name: "cluster-wide narrows on request", principal: wide, requested: "other", wantNS: "other", wantOK: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ns, ok := tt.principal.ListNamespace(tt.requested)
			if ns != tt.wantNS || ok != tt.wantOK {
				t.Errorf("ListNamespace(%q) = (%q, %v), want (%q, %v)", tt.requested, ns, ok, tt.wantNS, tt.wantOK)
			}
		})
	}
}

func TestWithGrants(t *testing.T) {
	v := WithGrants(verifier(t), Grants{ClusterWide: []string{"ns/sa", "x/y"}})
	p, err := v.Verify(t.Context(), "sa")
	if err != nil || !p.ClusterWide || p.PayloadReader {
		t.Fatalf("Verify(sa) = %+v, %v; want a cluster-wide principal that is no payload reader", p, err)
	}
	readers := WithGrants(verifier(t), Grants{PayloadReaders: []string{"ns/sa"}})
	if p, err := readers.Verify(t.Context(), "sa"); err != nil || p.ClusterWide || !p.PayloadReader {
		t.Errorf("Verify(sa) = %+v, %v; want a payload reader that is not cluster-wide", p, err)
	}
	other := WithGrants(verifier(t), Grants{ClusterWide: []string{"ns/other"}})
	if p, err := other.Verify(t.Context(), "sa"); err != nil || p.ClusterWide {
		t.Errorf("Verify(sa) = %+v, %v; want a principal without the grant", p, err)
	}
	if p, err := v.Verify(t.Context(), "user"); err != nil || p.ClusterWide {
		t.Errorf("a user that is not a ServiceAccount got a grant: %+v, %v", p, err)
	}
	if _, err := v.Verify(t.Context(), "nope"); !errors.Is(err, ErrUnauthenticated) {
		t.Errorf("Verify(nope) error = %v, want ErrUnauthenticated", err)
	}
}
