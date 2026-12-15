package app

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/cellodotdev/cello/internal/platform/authn"
)

type fakeReviews struct {
	status authenticationv1.TokenReviewStatus
	err    error
	got    *authenticationv1.TokenReview
}

func (f *fakeReviews) Create(_ context.Context, review *authenticationv1.TokenReview, _ metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
	f.got = review
	if f.err != nil {
		return nil, f.err
	}
	return &authenticationv1.TokenReview{Status: f.status}, nil
}

func TestTokenReviewVerifier(t *testing.T) {
	const audience = "cello"
	tests := []struct {
		name    string
		status  authenticationv1.TokenReviewStatus
		want    authn.Principal
		subject string
		wantErr error
	}{
		{
			name: "pod-bound ServiceAccount",
			status: authenticationv1.TokenReviewStatus{
				Authenticated: true, Audiences: []string{audience},
				User: authenticationv1.UserInfo{
					Username: "system:serviceaccount:cello-dev:worker",
					Extra: map[string]authenticationv1.ExtraValue{
						"authentication.kubernetes.io/pod-uid":  {"uid-1"},
						"authentication.kubernetes.io/pod-name": {"pod-1"},
					},
				},
			},
			want:    authn.Principal{Username: "system:serviceaccount:cello-dev:worker", Namespace: "cello-dev", ServiceAccount: "worker", PodUID: "uid-1", PodName: "pod-1"},
			subject: "pod:uid-1",
		},
		{
			name: "unbound ServiceAccount",
			status: authenticationv1.TokenReviewStatus{
				Authenticated: true, Audiences: []string{audience, "https://kubernetes.default.svc"},
				User: authenticationv1.UserInfo{Username: "system:serviceaccount:ns:sa"},
			},
			want:    authn.Principal{Username: "system:serviceaccount:ns:sa", Namespace: "ns", ServiceAccount: "sa"},
			subject: "serviceaccount:ns/sa",
		},
		{
			name: "user that is not a ServiceAccount",
			status: authenticationv1.TokenReviewStatus{
				Authenticated: true, Audiences: []string{audience},
				User: authenticationv1.UserInfo{Username: "alice"},
			},
			want: authn.Principal{Username: "alice"},
		},
		{
			name:    "not authenticated",
			status:  authenticationv1.TokenReviewStatus{Error: "token has expired"},
			wantErr: authn.ErrUnauthenticated,
		},
		{
			name: "audience missing from the status",
			status: authenticationv1.TokenReviewStatus{
				Authenticated: true, Audiences: []string{"https://kubernetes.default.svc"},
				User: authenticationv1.UserInfo{Username: "system:serviceaccount:ns:sa"},
			},
			wantErr: authn.ErrUnauthenticated,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reviews := &fakeReviews{status: tt.status}
			got, err := tokenReviewVerifier{reviews: reviews, audience: audience}.Verify(t.Context(), "tok")
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Verify() error = %v, want %v", err, tt.wantErr)
			}
			if !reflect.DeepEqual(reviews.got.Spec.Audiences, []string{audience}) || reviews.got.Spec.Token != "tok" {
				t.Errorf("review spec = %+v, want audiences [%s]", reviews.got.Spec, audience)
			}
			if tt.wantErr != nil {
				return
			}
			if got != tt.want {
				t.Errorf("principal = %+v, want %+v", got, tt.want)
			}
			if tt.subject != "" && got.Subject() != tt.subject {
				t.Errorf("Subject() = %q, want %q", got.Subject(), tt.subject)
			}
		})
	}
}

func TestTokenReviewVerifierAPIError(t *testing.T) {
	const token = "eyJhbGciOi.secret.sig" //nolint:gosec // a fake token whose text must never reach the logs or errors
	reviews := &fakeReviews{err: errors.New("the server is unavailable")}
	_, err := tokenReviewVerifier{reviews: reviews, audience: "cello"}.Verify(t.Context(), token)
	if err == nil || errors.Is(err, authn.ErrUnauthenticated) {
		t.Fatalf("Verify() error = %v, want a non-ErrUnauthenticated error", err)
	}
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("error text contains the token: %v", err)
	}
}
