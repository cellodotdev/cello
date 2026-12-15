package pipelines

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/ratelimit"
)

func TestTriggerRateLimitPerClient(t *testing.T) {
	clock := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	mux := http.NewServeMux()
	Routes(mux, Deps{
		Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: &fakeTrigger{run: emailRun(), created: true}, MaxBodyBytes: 1 << 20,
		TriggerLimit: ratelimit.New(1, 2, func() time.Time { return clock }), Log: slog.New(slog.DiscardHandler),
	})
	clientA := authn.Principal{Username: "system:serviceaccount:cello-dev:a", Namespace: "cello-dev", ServiceAccount: "a"}
	clientB := authn.Principal{Username: "system:serviceaccount:cello-dev:b", Namespace: "cello-dev", ServiceAccount: "b"}
	trigger := func(p authn.Principal) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(authn.WithPrincipal(t.Context(), p), http.MethodPost, emailRunPath, strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	for i, want := range []int{http.StatusCreated, http.StatusCreated} {
		if rec := trigger(clientA); rec.Code != want {
			t.Fatalf("client A trigger %d = %d, want %d; body %s", i+1, rec.Code, want, rec.Body)
		}
	}
	rec := trigger(clientA)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("client A third trigger = %d, want 429; body %s", rec.Code, rec.Body)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}
	if want := `{"code":"rate_limited","error":"too many runs triggered; retry later"}`; strings.TrimSpace(rec.Body.String()) != want {
		t.Errorf("body = %s, want %s", rec.Body, want)
	}
	if rec := trigger(clientB); rec.Code != http.StatusCreated {
		t.Fatalf("client B trigger = %d, want 201: the limit is per client; body %s", rec.Code, rec.Body)
	}
}
