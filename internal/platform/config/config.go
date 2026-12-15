// Package config loads process configuration from the environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Config is the complete runtime configuration of the orchestrator process.
type Config struct {
	HTTPAddr    string
	MetricsAddr string
	DatabaseURL string
	LogLevel    slog.Level

	EngineInterval         time.Duration
	HeartbeatInterval      time.Duration
	WorkerTimeout          time.Duration
	PollTimeout            time.Duration
	PollRecheckInterval    time.Duration
	SweepInterval          time.Duration
	MaxAttempts            int
	DBMaxOpenConns         int
	DBMaxIdleConns         int
	DBStatementTimeout     time.Duration // Postgres statement_timeout of the server's pool; 0: none
	DBStartupTimeout       time.Duration // how long serve waits for the first database connection before it exits
	MaxBodyBytes           int64
	RunRetention           time.Duration // finished runs and bare tasks older than this are pruned; 0: no age pruning
	PruneInterval          time.Duration
	PruneBatchSize         int
	MetricsRefreshInterval time.Duration // how often gauges read from Postgres are refreshed

	// Object storage for payloads passed by reference. The feature is off when S3Endpoint is empty.
	S3Endpoint        string
	S3Bucket          string
	S3AccessKeyID     string
	S3SecretAccessKey string
	S3Region          string
	S3UseTLS          bool
	MaxPayloadBytes   int64 // largest payload accepted by reference; MaxBodyBytes up to 1 GiB

	// OTLPEndpoint is the base URL of an OTLP/HTTP trace receiver; trace export is off when it is empty.
	OTLPEndpoint string

	// WorkerOrchestratorURL is the orchestrator address the managed worker pods are told to register at.
	WorkerOrchestratorURL string
	// WorkerAutoscaleInterval is how often the autoscaler compares queue depth with replicas.
	WorkerAutoscaleInterval time.Duration
	// WorkerJobTTL is how long a finished Job of a Job-mode worker stage is kept before Kubernetes removes it; whole seconds.
	WorkerJobTTL time.Duration
	// WorkerScaleDownCooldown is how long a higher replica count must be unneeded before the autoscaler lowers it; 0: at once.
	WorkerScaleDownCooldown time.Duration

	// ShutdownTimeout is how long the HTTP server drains on SIGTERM: in-flight requests (results, heartbeats, uploads)
	// finish within it, while held polls are answered 503 at once.
	ShutdownTimeout time.Duration

	// LeaderElection makes the replicas elect one leader for the run engine, the reaper, the pruners, the autoscaler
	// and the Pipeline controller; the API serves on every replica.
	LeaderElection bool
	// LeaderElectionID names the Lease that holds the election.
	LeaderElectionID string
	// LeaderElectionNamespace is the namespace of that Lease; empty means the namespace the pod runs in.
	LeaderElectionNamespace string
	// LeaseDuration is how long a leader's lease is valid without renewal; a failed-over leader takes over after
	// this plus up to RetryPeriod.
	LeaseDuration time.Duration
	// RenewDeadline is how long the leader keeps retrying a renewal before it gives up leading.
	RenewDeadline time.Duration
	// RetryPeriod is how often a candidate tries to acquire or renew the lease.
	RetryPeriod time.Duration

	// PprofEnabled serves the pprof endpoints on the metrics port; it must stay cluster-internal.
	PprofEnabled bool
	// DevBareTasks serves POST /v1/tasks, which queues tasks outside any run; development only.
	DevBareTasks bool

	// AuthAudience is the audience every bearer token must carry (ADR-0014).
	AuthAudience string
	// HTTPReadTimeout, HTTPWriteTimeout and HTTPIdleTimeout bound a connection of the API server. The write timeout
	// covers held polls, so it must exceed PollTimeout.
	HTTPReadTimeout  time.Duration
	HTTPWriteTimeout time.Duration
	HTTPIdleTimeout  time.Duration
	// TriggerRateLimit is the runs per second one ServiceAccount may start through the API, per replica;
	// TriggerRateBurst is how many it may start at once.
	TriggerRateLimit int
	TriggerRateBurst int

	// AuthClusterPrincipals are the ServiceAccounts, as "namespace/name", that may act in every namespace.
	AuthClusterPrincipals []string
	// AuthPayloadPrincipals are the ServiceAccounts, as "namespace/name", whose task reads include inputs and outputs.
	AuthPayloadPrincipals []string
}

// pollWriteMargin is what HTTP_WRITE_TIMEOUT must exceed POLL_TIMEOUT by: a held poll answers just before the
// poll timeout, and the write timeout runs from the end of the request headers.
const pollWriteMargin = 10 * time.Second

// Load reads configuration through getenv (os.Getenv in production).
func Load(getenv func(string) string) (Config, error) {
	cfg := Config{
		HTTPAddr:    getenv("HTTP_ADDR"),
		MetricsAddr: getenv("METRICS_ADDR"),
		DatabaseURL: getenv("DATABASE_URL"),
		LogLevel:    slog.LevelInfo,
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = ":8080"
	}
	if cfg.MetricsAddr == "" {
		cfg.MetricsAddr = ":8082"
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL is required")
	}
	if v := getenv("LOG_LEVEL"); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			return Config{}, fmt.Errorf("config: invalid LOG_LEVEL %q: %w", v, err)
		}
	}

	p := parser{getenv: getenv}
	cfg.EngineInterval = p.duration("ENGINE_INTERVAL", time.Second, 100*time.Millisecond, time.Minute, false)
	cfg.HeartbeatInterval = p.duration("WORKER_HEARTBEAT_INTERVAL", 10*time.Second, time.Second, 5*time.Minute, true)
	cfg.WorkerTimeout = p.duration("WORKER_TIMEOUT", 30*time.Second, 2*time.Second, time.Hour, true)
	cfg.PollTimeout = p.duration("POLL_TIMEOUT", 20*time.Second, time.Second, 5*time.Minute, true)
	cfg.PollRecheckInterval = p.duration("POLL_RECHECK_INTERVAL", 5*time.Second, 100*time.Millisecond, 5*time.Minute, false)
	cfg.SweepInterval = p.duration("SWEEP_INTERVAL", 5*time.Second, 100*time.Millisecond, 5*time.Minute, false)
	cfg.MaxAttempts = p.integer("MAX_ATTEMPTS", 3, 1, 100)
	cfg.DBMaxOpenConns = p.integer("DB_MAX_OPEN_CONNS", 10, 1, 1000)
	cfg.DBMaxIdleConns = p.integer("DB_MAX_IDLE_CONNS", 5, 0, 1000)
	cfg.DBStatementTimeout = p.durationOrZero("DB_STATEMENT_TIMEOUT", 30*time.Second, 100*time.Millisecond, time.Hour)
	cfg.DBStartupTimeout = p.duration("DB_STARTUP_TIMEOUT", 5*time.Minute, time.Second, 24*time.Hour, false)
	cfg.MaxBodyBytes = int64(p.integer("MAX_BODY_BYTES", 1<<20, 1024, 64<<20))
	cfg.RunRetention = p.durationOrZero("RUN_RETENTION", 168*time.Hour, time.Minute, 87600*time.Hour)
	cfg.PruneInterval = p.duration("PRUNE_INTERVAL", time.Minute, time.Second, 24*time.Hour, false)
	cfg.PruneBatchSize = p.integer("PRUNE_BATCH_SIZE", 100, 1, 10000)
	cfg.HTTPReadTimeout = p.duration("HTTP_READ_TIMEOUT", 2*time.Minute, time.Second, time.Hour, false)
	cfg.HTTPWriteTimeout = p.duration("HTTP_WRITE_TIMEOUT", 2*time.Minute, time.Second, time.Hour, false)
	cfg.HTTPIdleTimeout = p.duration("HTTP_IDLE_TIMEOUT", 2*time.Minute, time.Second, time.Hour, false)
	cfg.TriggerRateLimit = p.integer("TRIGGER_RATE_LIMIT", 10, 1, 10000)
	cfg.TriggerRateBurst = p.integer("TRIGGER_RATE_BURST", 50, 1, 100000)
	cfg.MetricsRefreshInterval = p.duration("METRICS_REFRESH_INTERVAL", time.Minute, time.Second, time.Hour, false)
	cfg.S3Endpoint = getenv("S3_ENDPOINT")
	cfg.S3Bucket = getenv("S3_BUCKET")
	cfg.S3AccessKeyID = getenv("S3_ACCESS_KEY_ID")
	cfg.S3SecretAccessKey = getenv("S3_SECRET_ACCESS_KEY")
	cfg.S3Region = getenv("S3_REGION")
	if cfg.S3Region == "" {
		cfg.S3Region = "us-east-1"
	}
	cfg.S3UseTLS = p.boolean("S3_USE_TLS", true)
	cfg.MaxPayloadBytes = int64(p.integer("MAX_PAYLOAD_BYTES", 16<<20, int(cfg.MaxBodyBytes), 1<<30))
	cfg.OTLPEndpoint = getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	cfg.WorkerOrchestratorURL = getenv("WORKER_ORCHESTRATOR_URL")
	if cfg.WorkerOrchestratorURL == "" {
		cfg.WorkerOrchestratorURL = "http://orchestrator.cello.svc:8080"
	}
	cfg.WorkerAutoscaleInterval = p.duration("WORKER_AUTOSCALE_INTERVAL", 5*time.Second, time.Second, 5*time.Minute, false)
	cfg.WorkerScaleDownCooldown = p.durationOrZero("WORKER_SCALE_DOWN_COOLDOWN", 5*time.Minute, time.Second, 24*time.Hour)
	cfg.WorkerJobTTL = p.durationOrZero("WORKER_JOB_TTL", 10*time.Minute, time.Second, 168*time.Hour)
	cfg.ShutdownTimeout = p.duration("SHUTDOWN_TIMEOUT", 30*time.Second, time.Second, 10*time.Minute, false)
	cfg.LeaderElection = p.boolean("LEADER_ELECTION", true)
	cfg.LeaderElectionID = leaderElectionID(&p, getenv)
	cfg.LeaderElectionNamespace = getenv("LEADER_ELECTION_NAMESPACE")
	cfg.LeaseDuration = p.duration("LEADER_ELECTION_LEASE_DURATION", 15*time.Second, 2*time.Second, 5*time.Minute, false)
	cfg.RenewDeadline = p.duration("LEADER_ELECTION_RENEW_DEADLINE", 10*time.Second, time.Second, 5*time.Minute, false)
	cfg.RetryPeriod = p.duration("LEADER_ELECTION_RETRY_PERIOD", 2*time.Second, 500*time.Millisecond, time.Minute, false)
	cfg.PprofEnabled = p.boolean("PPROF_ENABLED", false)
	cfg.DevBareTasks = p.boolean("DEV_BARE_TASKS", false)
	cfg.AuthAudience = getenv("AUTH_AUDIENCE")
	if cfg.AuthAudience == "" {
		cfg.AuthAudience = "cello"
	}
	cfg.AuthClusterPrincipals = p.principalList("AUTH_CLUSTER_PRINCIPALS")
	cfg.AuthPayloadPrincipals = p.principalList("AUTH_PAYLOAD_PRINCIPALS")
	if p.err != nil {
		return Config{}, p.err
	}

	if u, err := url.Parse(cfg.OTLPEndpoint); cfg.OTLPEndpoint != "" && (err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "") {
		return Config{}, fmt.Errorf("config: OTEL_EXPORTER_OTLP_ENDPOINT must be an http or https URL, got %q", cfg.OTLPEndpoint)
	}
	if u, err := url.Parse(cfg.WorkerOrchestratorURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return Config{}, fmt.Errorf("config: WORKER_ORCHESTRATOR_URL must be an http or https URL, got %q", cfg.WorkerOrchestratorURL)
	}
	if strings.ContainsAny(cfg.AuthAudience, " \t\n,") {
		return Config{}, fmt.Errorf("config: AUTH_AUDIENCE must not contain whitespace or commas, got %q", cfg.AuthAudience)
	}
	switch {
	case cfg.HeartbeatInterval >= cfg.WorkerTimeout:
		return Config{}, fmt.Errorf("config: WORKER_HEARTBEAT_INTERVAL (%s) must be shorter than WORKER_TIMEOUT (%s)", cfg.HeartbeatInterval, cfg.WorkerTimeout)
	case cfg.SweepInterval > cfg.WorkerTimeout:
		return Config{}, fmt.Errorf("config: SWEEP_INTERVAL (%s) must not exceed WORKER_TIMEOUT (%s)", cfg.SweepInterval, cfg.WorkerTimeout)
	case cfg.HTTPWriteTimeout < cfg.PollTimeout+pollWriteMargin:
		return Config{}, fmt.Errorf("config: HTTP_WRITE_TIMEOUT (%s) must exceed POLL_TIMEOUT (%s) by at least %s", cfg.HTTPWriteTimeout, cfg.PollTimeout, pollWriteMargin)
	case cfg.ShutdownTimeout <= cfg.PollTimeout:
		return Config{}, fmt.Errorf("config: SHUTDOWN_TIMEOUT (%s) must exceed POLL_TIMEOUT (%s)", cfg.ShutdownTimeout, cfg.PollTimeout)
	case cfg.RenewDeadline >= cfg.LeaseDuration:
		return Config{}, fmt.Errorf("config: LEADER_ELECTION_RENEW_DEADLINE (%s) must be shorter than LEADER_ELECTION_LEASE_DURATION (%s)", cfg.RenewDeadline, cfg.LeaseDuration)
	case float64(cfg.RenewDeadline) <= leaderElectionJitterFactor*float64(cfg.RetryPeriod):
		return Config{}, fmt.Errorf("config: LEADER_ELECTION_RENEW_DEADLINE (%s) must exceed 1.2 × LEADER_ELECTION_RETRY_PERIOD (%s)", cfg.RenewDeadline, cfg.RetryPeriod)
	case cfg.DBMaxIdleConns > cfg.DBMaxOpenConns:
		return Config{}, fmt.Errorf("config: DB_MAX_IDLE_CONNS (%d) must not exceed DB_MAX_OPEN_CONNS (%d)", cfg.DBMaxIdleConns, cfg.DBMaxOpenConns)
	case cfg.S3Endpoint != "" && (cfg.S3Bucket == "" || cfg.S3AccessKeyID == "" || cfg.S3SecretAccessKey == ""):
		return Config{}, errors.New("config: S3_BUCKET, S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY are required when S3_ENDPOINT is set")
	}
	return cfg, nil
}

// parser reads bounded values and remembers the first error.
type parser struct {
	getenv func(string) string
	err    error
}

func (p *parser) fail(name string, lo, hi any, raw string) {
	if p.err == nil {
		p.err = fmt.Errorf("config: %s must be between %v and %v, got %q", name, lo, hi, raw)
	}
}

// duration reads name as a Go duration in [lo, hi]; wholeSeconds additionally requires a multiple of one second.
func (p *parser) duration(name string, def, lo, hi time.Duration, wholeSeconds bool) time.Duration {
	raw := p.getenv(name)
	if raw == "" {
		return def
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < lo || d > hi || (wholeSeconds && d%time.Second != 0) {
		p.fail(name, lo, hi, raw)
		return def
	}
	return d
}

// durationOrZero reads name as a Go duration that is zero or in [lo, hi].
func (p *parser) durationOrZero(name string, def, lo, hi time.Duration) time.Duration {
	if raw := p.getenv(name); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d == 0 {
			return 0
		}
	}
	return p.duration(name, def, lo, hi, false)
}

// boolean reads name as a Go boolean literal (true, false, 1, 0).
func (p *parser) boolean(name string, def bool) bool {
	raw := p.getenv(name)
	if raw == "" {
		return def
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		if p.err == nil {
			p.err = fmt.Errorf("config: %s must be true or false, got %q", name, raw)
		}
		return def
	}
	return b
}

// leaderElectionJitterFactor is client-go's JitterFactor: the leader's retry wait is up to this much longer than
// RetryPeriod, and it must still fit in RenewDeadline.
const leaderElectionJitterFactor = 1.2

var (
	namespaceName      = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	dnsSubdomain       = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)
	serviceAccountName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
)

// principalList reads name as comma-separated "namespace/name" ServiceAccount references; unset is empty.
func (p *parser) principalList(name string) []string {
	raw := p.getenv(name)
	if raw == "" {
		return nil
	}
	var out []string
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		ns, sa, ok := strings.Cut(entry, "/")
		if !ok || len(ns) > 63 || len(sa) > 253 || !namespaceName.MatchString(ns) || !serviceAccountName.MatchString(sa) {
			if p.err == nil {
				p.err = fmt.Errorf("config: %s entry %q must be namespace/name of a ServiceAccount", name, entry)
			}
			return nil
		}
		out = append(out, entry)
	}
	return out
}

// integer reads name as an integer in [lo, hi].
func (p *parser) integer(name string, def, lo, hi int) int {
	raw := p.getenv(name)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < lo || n > hi {
		p.fail(name, lo, hi, raw)
		return def
	}
	return n
}

// leaderElectionID reads LEADER_ELECTION_ID, the name of the Lease, which must be a DNS subdomain.
func leaderElectionID(p *parser, getenv func(string) string) string {
	id := getenv("LEADER_ELECTION_ID")
	if id == "" {
		return "cello-orchestrator"
	}
	if len(id) > 253 || !dnsSubdomain.MatchString(id) {
		if p.err == nil {
			p.err = fmt.Errorf("config: LEADER_ELECTION_ID must be a DNS subdomain, got %q", id)
		}
	}
	return id
}
