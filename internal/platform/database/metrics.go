package database

import (
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics records connection pool statistics and LISTEN reconnects.
type Metrics struct {
	reconnects *prometheus.CounterVec
}

// NewMetrics registers the database metrics of ADR-0008 in reg. The pool gauges are read from
// db.Stats() on every scrape. collectors.NewDBStatsCollector is not used: it exports go_sql_* names.
func NewMetrics(reg prometheus.Registerer, db *sql.DB) *Metrics {
	m := &Metrics{
		reconnects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_db_listen_reconnects_total",
			Help: "Times a LISTEN connection was lost and had to be re-established.",
		}, []string{"channel"}),
	}
	reg.MustRegister(m.reconnects, newPoolCollector(db))
	return m
}

func (m *Metrics) reconnected(channel string) {
	if m == nil {
		return
	}
	m.reconnects.WithLabelValues(channel).Inc()
}

// poolCollector exports sql.DBStats.
type poolCollector struct {
	db           *sql.DB
	open         *prometheus.Desc
	inUse        *prometheus.Desc
	idle         *prometheus.Desc
	maxOpen      *prometheus.Desc
	waitCount    *prometheus.Desc
	waitDuration *prometheus.Desc
}

func newPoolCollector(db *sql.DB) *poolCollector {
	desc := func(name, help string) *prometheus.Desc { return prometheus.NewDesc(name, help, nil, nil) }
	return &poolCollector{
		db:           db,
		open:         desc("cello_db_connections_open", "Open connections, in use and idle."),
		inUse:        desc("cello_db_connections_in_use", "Connections currently in use."),
		idle:         desc("cello_db_connections_idle", "Idle connections."),
		maxOpen:      desc("cello_db_connections_max_open", "Configured maximum of open connections (DB_MAX_OPEN_CONNS)."),
		waitCount:    desc("cello_db_connections_wait_count_total", "Requests that had to wait for a free connection."),
		waitDuration: desc("cello_db_connections_wait_duration_seconds_total", "Total time requests waited for a free connection."),
	}
}

func (c *poolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.open, c.inUse, c.idle, c.maxOpen, c.waitCount, c.waitDuration} {
		ch <- d
	}
}

func (c *poolCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.db.Stats()
	ch <- prometheus.MustNewConstMetric(c.open, prometheus.GaugeValue, float64(st.OpenConnections))
	ch <- prometheus.MustNewConstMetric(c.inUse, prometheus.GaugeValue, float64(st.InUse))
	ch <- prometheus.MustNewConstMetric(c.idle, prometheus.GaugeValue, float64(st.Idle))
	ch <- prometheus.MustNewConstMetric(c.maxOpen, prometheus.GaugeValue, float64(st.MaxOpenConnections))
	ch <- prometheus.MustNewConstMetric(c.waitCount, prometheus.CounterValue, float64(st.WaitCount))
	ch <- prometheus.MustNewConstMetric(c.waitDuration, prometheus.CounterValue, st.WaitDuration.Seconds())
}
