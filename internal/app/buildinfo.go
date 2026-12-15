package app

import (
	"runtime"
	"runtime/debug"

	"github.com/prometheus/client_golang/prometheus"
)

// buildVersion is the module version of the binary, or "unknown" when the build has none.
func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Version == "" {
		return "unknown"
	}
	return info.Main.Version
}

// buildCommit is the VCS revision the binary was built from, or "unknown" (an image build without .git).
func buildCommit() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			return s.Value
		}
	}
	return "unknown"
}

// registerBuildInfo registers cello_build_info, a gauge that is always 1 and carries the build.
func registerBuildInfo(reg prometheus.Registerer) {
	g := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cello_build_info",
		Help: "Build of the running binary; always 1.",
		ConstLabels: prometheus.Labels{
			"version":    buildVersion(),
			"commit":     buildCommit(),
			"go_version": runtime.Version(),
		},
	})
	g.Set(1)
	reg.MustRegister(g)
}
