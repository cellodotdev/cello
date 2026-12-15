package app

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/cellodotdev/cello/internal/platform/authn"
)

// tokenCacheTTL is how long a TokenReview result is reused: a deleted pod or ServiceAccount is refused at most this
// late (ADR-0014).
const tokenCacheTTL = time.Minute

const (
	serviceAccountPrefix = "system:serviceaccount:"
	extraPodUID          = "authentication.kubernetes.io/pod-uid"
	extraPodName         = "authentication.kubernetes.io/pod-name"
)

// tokenReviews is the part of the client-go TokenReviewInterface that tokenReviewVerifier uses.
type tokenReviews interface {
	Create(ctx context.Context, review *authenticationv1.TokenReview, opts metav1.CreateOptions) (*authenticationv1.TokenReview, error)
}

// +kubebuilder:rbac:groups=authentication.k8s.io,resources=tokenreviews,verbs=create

// tokenReviewVerifier validates bearer tokens with the Kubernetes TokenReview API.
type tokenReviewVerifier struct {
	reviews  tokenReviews
	audience string
}

// Verify asks the API server to review token for the configured audience.
func (v tokenReviewVerifier) Verify(ctx context.Context, token string) (authn.Principal, error) {
	review, err := v.reviews.Create(ctx, &authenticationv1.TokenReview{
		Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: []string{v.audience}},
	}, metav1.CreateOptions{})
	if err != nil {
		// The API error text never contains the token; the wrap adds none either.
		return authn.Principal{}, fmt.Errorf("app: token review: %w", err)
	}
	if !review.Status.Authenticated || !slices.Contains(review.Status.Audiences, v.audience) {
		return authn.Principal{}, authn.ErrUnauthenticated
	}

	user := review.Status.User
	p := authn.Principal{Username: user.Username}
	if rest, ok := strings.CutPrefix(user.Username, serviceAccountPrefix); ok {
		if namespace, name, ok := strings.Cut(rest, ":"); ok && namespace != "" && name != "" {
			p.Namespace, p.ServiceAccount = namespace, name
		}
	}
	p.PodUID = single(user.Extra[extraPodUID])
	p.PodName = single(user.Extra[extraPodName])
	return p, nil
}

func single(values authenticationv1.ExtraValue) string {
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

// authenticate guards mux with bearer authentication; the probes stay open so that kubelet needs no credential.
func authenticate(v authn.Verifier, log *slog.Logger, mux *http.ServeMux) http.Handler {
	return authn.Middleware(v, log, mux, "/healthz", "/readyz")
}
