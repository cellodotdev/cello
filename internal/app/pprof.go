package app

import (
	"net/http"
	"net/http/pprof" // used by name: the handlers are mounted only on the metrics server and only when PPROF_ENABLED is set, never on http.DefaultServeMux

	"github.com/cellodotdev/cello/internal/platform/config"
)

// metricsHandlers returns the extra handlers of the metrics server: the pprof endpoints when
// PPROF_ENABLED is set, none otherwise. The metrics port must stay cluster-internal.
func metricsHandlers(cfg config.Config) map[string]http.Handler {
	if !cfg.PprofEnabled {
		return nil
	}
	return map[string]http.Handler{
		"/debug/pprof/":        http.HandlerFunc(pprof.Index),
		"/debug/pprof/cmdline": http.HandlerFunc(pprof.Cmdline),
		"/debug/pprof/profile": http.HandlerFunc(pprof.Profile),
		"/debug/pprof/symbol":  http.HandlerFunc(pprof.Symbol),
		"/debug/pprof/trace":   http.HandlerFunc(pprof.Trace),
	}
}
