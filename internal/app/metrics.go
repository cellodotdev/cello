package app

import (
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
	"github.com/cellodotdev/cello/internal/platform/metricsx"
	"github.com/cellodotdev/cello/internal/workers"
)

// appMetrics are the metrics of every module, registered in one registry.
type appMetrics struct {
	Pipelines  *pipelines.Metrics
	Workers    *workers.Metrics
	HTTP       *httpx.Metrics
	DB         *database.Metrics
	Collectors *metricsx.CollectorMetrics
}

// newMetrics registers every metric of the orchestrator in reg. It is the only place that does, so the
// tests that compare dashboards and docs with the code see all of them.
func newMetrics(reg prometheus.Registerer, db *sql.DB) appMetrics {
	registerBuildInfo(reg)
	return appMetrics{
		Pipelines:  pipelines.NewMetrics(reg),
		Workers:    workers.NewMetrics(reg),
		HTTP:       httpx.NewMetrics(reg),
		DB:         database.NewMetrics(reg, db),
		Collectors: metricsx.NewCollectorMetrics(reg),
	}
}
