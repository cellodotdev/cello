// Package authn authenticates HTTP requests with bearer tokens (ADR-0014) and carries the caller in the request context.
package authn

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// ErrUnauthenticated is returned by a Verifier for a token that is not valid: unknown, expired or of the wrong audience.
var ErrUnauthenticated = errors.New("authn: credential is not valid")

// Error codes of the 401 and 403 responses, shared with the {"code","error"} body of the API.
const (
	CodeUnauthenticated = "unauthenticated"
	CodeForbidden       = "forbidden"
)

// Principal is the authenticated caller.
type Principal struct {
	Username       string // as Kubernetes reports it
	Namespace      string // ServiceAccount namespace; "" for a user that is not a ServiceAccount
	ServiceAccount string // ServiceAccount name; "" likewise
	PodName        string // set for a token bound to a pod
	PodUID         string
	ClusterWide    bool // listed in AUTH_CLUSTER_PRINCIPALS; may act in every namespace
	PayloadReader  bool // listed in AUTH_PAYLOAD_PRINCIPALS; task reads include input and output
}

// Permits reports whether the principal may act in namespace: its own, or any with a cluster-wide grant.
// "" (bare tasks, unscoped workers, records without a namespace) belongs to no namespace and needs the grant.
func (p Principal) Permits(namespace string) bool {
	return p.ClusterWide || (namespace != "" && namespace == p.Namespace)
}

// ListNamespace resolves the namespace a list answers for when the caller asks for requested ("" for no
// preference). A cluster-wide caller gets what it asked for, "" meaning every namespace. Any other caller gets
// its own namespace, and ok is false for a request outside it: the caller answers an empty list, never 403.
func (p Principal) ListNamespace(requested string) (namespace string, ok bool) {
	switch {
	case p.ClusterWide:
		return requested, true
	case requested == "" || requested == p.Namespace:
		return p.Namespace, true
	default:
		return "", false
	}
}

// IsServiceAccount reports whether the principal is a Kubernetes ServiceAccount.
func (p Principal) IsServiceAccount() bool { return p.Namespace != "" && p.ServiceAccount != "" }

// Subject identifies the credential a worker session is bound to: the pod for a pod-bound token, else the ServiceAccount.
func (p Principal) Subject() string {
	if p.PodUID != "" {
		return "pod:" + p.PodUID
	}
	return "serviceaccount:" + p.Namespace + "/" + p.ServiceAccount
}

// Verifier validates a bearer token.
type Verifier interface {
	// Verify returns ErrUnauthenticated (possibly wrapped) for a token that is not valid; any other error means that
	// validation was not possible.
	Verify(ctx context.Context, token string) (Principal, error)
}

// VerifierFunc adapts a function to Verifier.
type VerifierFunc func(ctx context.Context, token string) (Principal, error)

// Verify calls f.
func (f VerifierFunc) Verify(ctx context.Context, token string) (Principal, error) {
	return f(ctx, token)
}

// Grants lists the ServiceAccounts, as "namespace/name", that hold the grants beyond a namespace.
type Grants struct {
	ClusterWide    []string // may act in every namespace
	PayloadReaders []string // may read task inputs and outputs through the API (ADR-0016)
}

// WithGrants returns a Verifier that marks the principals v accepts with the grants in g.
func WithGrants(v Verifier, g Grants) Verifier {
	return VerifierFunc(func(ctx context.Context, token string) (Principal, error) {
		p, err := v.Verify(ctx, token)
		if err != nil {
			return p, err
		}
		if p.IsServiceAccount() {
			name := p.Namespace + "/" + p.ServiceAccount
			p.ClusterWide = slices.Contains(g.ClusterWide, name)
			p.PayloadReader = slices.Contains(g.PayloadReaders, name)
		}
		return p, nil
	})
}

type principalKey struct{}

// WithPrincipal returns ctx carrying p.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom returns the caller that Middleware authenticated.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

type errorBody struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

// Unauthenticated writes the 401 response, with the challenge a client needs to retry with a token.
func Unauthenticated(w http.ResponseWriter, text string) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	httpx.WriteJSON(w, http.StatusUnauthorized, errorBody{Code: CodeUnauthenticated, Error: text})
}

// Forbidden writes the 403 response.
func Forbidden(w http.ResponseWriter, text string) {
	httpx.WriteJSON(w, http.StatusForbidden, errorBody{Code: CodeForbidden, Error: text})
}

// Require answers 401 to a request that carries no principal. Middleware rejects such requests before they reach a
// route; this keeps a handler wired outside it from serving anonymous callers.
func Require(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := PrincipalFrom(r.Context()); !ok {
			Unauthenticated(w, "a bearer token is required")
			return
		}
		next(w, r)
	}
}

// Middleware serves mux for requests that carry a valid ServiceAccount token, with the principal in the request
// context. Requests whose path is exactly one of open skip authentication.
func Middleware(v Verifier, log *slog.Logger, mux *http.ServeMux, open ...string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, path := range open {
			if r.URL.Path == path {
				mux.ServeHTTP(w, r)
				return
			}
		}
		// The metrics middleware outside reads r.Pattern after this handler returns. mux.ServeHTTP below receives a
		// copy of r, so the pattern is set here for accepted and rejected requests alike.
		_, r.Pattern = mux.Handler(r)

		token, ok := bearerToken(r.Header.Get("Authorization"))
		if !ok {
			Unauthenticated(w, "a bearer token is required")
			return
		}
		p, err := v.Verify(r.Context(), token)
		switch {
		case errors.Is(err, ErrUnauthenticated):
			Unauthenticated(w, "the bearer token is not valid")
			return
		case err != nil:
			log.ErrorContext(r.Context(), "authenticate request failed", "error", err)
			httpx.WriteJSON(w, http.StatusInternalServerError, errorBody{Code: "internal", Error: "internal error"})
			return
		}
		if !p.IsServiceAccount() {
			Forbidden(w, "only Kubernetes ServiceAccount tokens are accepted")
			return
		}
		mux.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
	})
}

// bearerToken extracts the token of an "Authorization: Bearer <token>" header.
func bearerToken(header string) (string, bool) {
	scheme, token, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" || strings.Contains(token, " ") {
		return "", false
	}
	return token, true
}
