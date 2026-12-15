package httpx

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func exposition(t *testing.T, reg *prometheus.Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

func TestMetricsMiddlewareLabelsRoutesByPattern(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/runs/{runId}", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("/healthz", func(http.ResponseWriter, *http.Request) {})
	handler := m.Middleware(mux)

	for _, req := range []struct{ method, path string }{
		{http.MethodGet, "/v1/runs/abc"},
		{http.MethodGet, "/v1/runs/def"},
		{http.MethodGet, "/nope"},
		{"BREW", "/v1/runs/abc"},
		{http.MethodGet, "/healthz"},
	} {
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), req.method, req.path, nil))
	}

	out := exposition(t, reg)
	for _, want := range []string{
		`cello_http_requests_total{code="200",method="GET",route="/v1/runs/{runId}"} 2`,
		`cello_http_requests_total{code="404",method="GET",route="unmatched"} 1`,
		`cello_http_requests_total{code="405",method="other",route="unmatched"} 1`,
		`cello_http_requests_total{code="200",method="GET",route="/healthz"} 1`,
		`cello_http_request_duration_seconds_count{code="200",method="GET",route="/v1/runs/{runId}"} 2`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("exposition lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "abc") || strings.Contains(out, "def") {
		t.Errorf("a raw path leaked into the labels:\n%s", out)
	}
}
