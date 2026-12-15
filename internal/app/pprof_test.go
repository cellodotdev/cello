package app

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/cellodotdev/cello/internal/platform/config"
)

// metricsMux mounts the handlers the way the controller-runtime metrics server does.
func metricsMux(cfg config.Config) *http.ServeMux {
	mux := http.NewServeMux()
	for path, h := range metricsHandlers(cfg) {
		mux.Handle(path, h)
	}
	return mux
}

func TestPprofIsOffByDefault(t *testing.T) {
	rec := httptest.NewRecorder()
	metricsMux(config.Config{}).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("GET /debug/pprof/ = %d, want 404 while PPROF_ENABLED is unset", rec.Code)
	}
}

func TestPprofServesProfilesWhenEnabled(t *testing.T) {
	rec := httptest.NewRecorder()
	metricsMux(config.Config{PprofEnabled: true}).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/debug/pprof/heap", nil))
	if rec.Code != http.StatusOK || rec.Body.Len() == 0 || rec.Header().Get("Content-Type") != "application/octet-stream" {
		t.Errorf("GET /debug/pprof/heap = %d %q with %d bytes, want 200 application/octet-stream and a body", rec.Code, rec.Header().Get("Content-Type"), rec.Body.Len())
	}
}
