package httpx

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics records the request counter and latency histogram of ADR-0008.
type Metrics struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// NewMetrics registers the HTTP metrics in reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	labels := []string{"route", "method", "code"}
	m := &Metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_http_requests_total",
			Help: "HTTP requests by route pattern, method and status code.",
		}, labels),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cello_http_request_duration_seconds",
			Help:    "HTTP request duration by route pattern, method and status code; held worker polls last up to POLL_TIMEOUT.",
			Buckets: []float64{0.005, 0.025, 0.1, 0.5, 1, 5, 10, 30},
		}, labels),
	}
	reg.MustRegister(m.requests, m.duration)
	return m
}

// Middleware records every request that next handles. The route label is the pattern of the ServeMux
// that next ends in, without its method, or "unmatched": it never contains a raw path.
func (m *Metrics) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := NewStatusRecorder(w)
		next.ServeHTTP(rec, r)
		// ServeMux stores the matched pattern in r, so it is known only after next returned.
		labels := []string{routeLabel(r.Pattern), methodLabel(r.Method), strconv.Itoa(rec.Status)}
		m.requests.WithLabelValues(labels...).Inc()
		m.duration.WithLabelValues(labels...).Observe(time.Since(start).Seconds())
	})
}

func routeLabel(pattern string) string {
	if pattern == "" {
		return "unmatched"
	}
	if _, route, found := strings.Cut(pattern, " "); found {
		return route
	}
	return pattern
}

// methodLabel keeps the label bounded: a client can send any token as the method.
func methodLabel(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodOptions, http.MethodConnect, http.MethodTrace:
		return method
	}
	return "other"
}
