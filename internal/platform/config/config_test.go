package config

import (
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoad(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		wantErr     bool
		wantAddr    string
		wantMetrics string
		wantLevel   slog.Level
	}{
		{name: "missing database url", env: map[string]string{}, wantErr: true},
		{
			name:        "defaults",
			env:         map[string]string{"DATABASE_URL": "postgres://x"},
			wantAddr:    ":8080",
			wantMetrics: ":8082",
			wantLevel:   slog.LevelInfo,
		},
		{
			name:        "custom metrics addr",
			env:         map[string]string{"DATABASE_URL": "postgres://x", "METRICS_ADDR": ":9102"},
			wantAddr:    ":8080",
			wantMetrics: ":9102",
			wantLevel:   slog.LevelInfo,
		},
		{
			name:        "debug level and custom addr",
			env:         map[string]string{"DATABASE_URL": "postgres://x", "LOG_LEVEL": "debug", "HTTP_ADDR": ":9999"},
			wantAddr:    ":9999",
			wantMetrics: ":8082",
			wantLevel:   slog.LevelDebug,
		},
		{name: "invalid level", env: map[string]string{"DATABASE_URL": "postgres://x", "LOG_LEVEL": "loud"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := Load(env(tt.env))
			if (err != nil) != tt.wantErr {
				t.Fatalf("Load() error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			if cfg.HTTPAddr != tt.wantAddr {
				t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, tt.wantAddr)
			}
			if cfg.MetricsAddr != tt.wantMetrics {
				t.Errorf("MetricsAddr = %q, want %q", cfg.MetricsAddr, tt.wantMetrics)
			}
			if cfg.LogLevel != tt.wantLevel {
				t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, tt.wantLevel)
			}
		})
	}
}

func TestLoadDefaultsAndBounds(t *testing.T) {
	cfg, err := Load(env(map[string]string{"DATABASE_URL": "postgres://x"}))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	want := Config{
		EngineInterval:         time.Second,
		HeartbeatInterval:      10 * time.Second,
		WorkerTimeout:          30 * time.Second,
		PollTimeout:            20 * time.Second,
		PollRecheckInterval:    5 * time.Second,
		SweepInterval:          5 * time.Second,
		MaxAttempts:            3,
		DBMaxOpenConns:         10,
		DBMaxIdleConns:         5,
		DBStatementTimeout:     30 * time.Second,
		DBStartupTimeout:       5 * time.Minute,
		MaxBodyBytes:           1 << 20,
		RunRetention:           168 * time.Hour,
		PruneInterval:          time.Minute,
		PruneBatchSize:         100,
		MetricsRefreshInterval: time.Minute,
		S3Region:               "us-east-1",
		S3UseTLS:               true,
		MaxPayloadBytes:        16 << 20,
		WorkerOrchestratorURL:  "http://orchestrator.cello.svc:8080",
		HTTPReadTimeout:        2 * time.Minute,
		HTTPWriteTimeout:       2 * time.Minute,
		HTTPIdleTimeout:        2 * time.Minute,
		TriggerRateLimit:       10,
		TriggerRateBurst:       50,

		WorkerAutoscaleInterval: 5 * time.Second,
		WorkerScaleDownCooldown: 5 * time.Minute,
		WorkerJobTTL:            10 * time.Minute,
		AuthAudience:            "cello",
		ShutdownTimeout:         30 * time.Second,
		LeaderElection:          true,
		LeaderElectionID:        "cello-orchestrator",
		LeaseDuration:           15 * time.Second,
		RenewDeadline:           10 * time.Second,
		RetryPeriod:             2 * time.Second,
	}
	got := cfg
	got.HTTPAddr, got.MetricsAddr, got.DatabaseURL, got.LogLevel = "", "", "", 0
	if !reflect.DeepEqual(got, want) {
		t.Errorf("defaults = %+v, want %+v", got, want)
	}

	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{name: "engine interval at minimum", env: map[string]string{"ENGINE_INTERVAL": "100ms"}},
		{name: "engine interval below minimum", env: map[string]string{"ENGINE_INTERVAL": "99ms"}, wantErr: `config: ENGINE_INTERVAL must be between 100ms and 1m0s, got "99ms"`},
		{name: "engine interval above maximum", env: map[string]string{"ENGINE_INTERVAL": "61s"}, wantErr: `config: ENGINE_INTERVAL must be between 100ms and 1m0s, got "61s"`},
		{name: "engine interval not a duration", env: map[string]string{"ENGINE_INTERVAL": "soon"}, wantErr: `config: ENGINE_INTERVAL must be between 100ms and 1m0s, got "soon"`},
		{name: "heartbeat below minimum", env: map[string]string{"WORKER_HEARTBEAT_INTERVAL": "500ms"}, wantErr: "config: WORKER_HEARTBEAT_INTERVAL must be between"},
		{name: "heartbeat above maximum", env: map[string]string{"WORKER_HEARTBEAT_INTERVAL": "6m", "WORKER_TIMEOUT": "1h"}, wantErr: "config: WORKER_HEARTBEAT_INTERVAL must be between"},
		{name: "heartbeat not whole seconds", env: map[string]string{"WORKER_HEARTBEAT_INTERVAL": "1500ms"}, wantErr: "config: WORKER_HEARTBEAT_INTERVAL must be between"},
		{name: "worker timeout below minimum", env: map[string]string{"WORKER_TIMEOUT": "1s", "WORKER_HEARTBEAT_INTERVAL": "1s"}, wantErr: "config: WORKER_TIMEOUT must be between"},
		{name: "worker timeout above maximum", env: map[string]string{"WORKER_TIMEOUT": "2h"}, wantErr: "config: WORKER_TIMEOUT must be between"},
		{name: "worker timeout not whole seconds", env: map[string]string{"WORKER_TIMEOUT": "30500ms"}, wantErr: "config: WORKER_TIMEOUT must be between"},
		{name: "poll timeout below minimum", env: map[string]string{"POLL_TIMEOUT": "999ms"}, wantErr: "config: POLL_TIMEOUT must be between"},
		{name: "poll timeout above maximum", env: map[string]string{"POLL_TIMEOUT": "6m"}, wantErr: "config: POLL_TIMEOUT must be between"},
		{name: "poll timeout not whole seconds", env: map[string]string{"POLL_TIMEOUT": "2500ms"}, wantErr: "config: POLL_TIMEOUT must be between"},
		{name: "poll recheck below minimum", env: map[string]string{"POLL_RECHECK_INTERVAL": "99ms"}, wantErr: "config: POLL_RECHECK_INTERVAL must be between"},
		{name: "poll recheck above maximum", env: map[string]string{"POLL_RECHECK_INTERVAL": "6m"}, wantErr: "config: POLL_RECHECK_INTERVAL must be between"},
		{name: "sweep below minimum", env: map[string]string{"SWEEP_INTERVAL": "99ms"}, wantErr: "config: SWEEP_INTERVAL must be between"},
		{name: "sweep above maximum", env: map[string]string{"SWEEP_INTERVAL": "6m", "WORKER_TIMEOUT": "1h"}, wantErr: "config: SWEEP_INTERVAL must be between"},
		{name: "max attempts at minimum", env: map[string]string{"MAX_ATTEMPTS": "1"}},
		{name: "max attempts at maximum", env: map[string]string{"MAX_ATTEMPTS": "100"}},
		{name: "max attempts zero", env: map[string]string{"MAX_ATTEMPTS": "0"}, wantErr: `config: MAX_ATTEMPTS must be between 1 and 100, got "0"`},
		{name: "max attempts above maximum", env: map[string]string{"MAX_ATTEMPTS": "101"}, wantErr: "config: MAX_ATTEMPTS must be between"},
		{name: "max attempts not a number", env: map[string]string{"MAX_ATTEMPTS": "many"}, wantErr: "config: MAX_ATTEMPTS must be between"},
		{name: "open conns zero", env: map[string]string{"DB_MAX_OPEN_CONNS": "0"}, wantErr: "config: DB_MAX_OPEN_CONNS must be between"},
		{name: "open conns above maximum", env: map[string]string{"DB_MAX_OPEN_CONNS": "1001"}, wantErr: "config: DB_MAX_OPEN_CONNS must be between"},
		{name: "idle conns zero", env: map[string]string{"DB_MAX_IDLE_CONNS": "0"}},
		{name: "idle conns negative", env: map[string]string{"DB_MAX_IDLE_CONNS": "-1"}, wantErr: "config: DB_MAX_IDLE_CONNS must be between"},
		{name: "idle conns above maximum", env: map[string]string{"DB_MAX_IDLE_CONNS": "1001", "DB_MAX_OPEN_CONNS": "1000"}, wantErr: "config: DB_MAX_IDLE_CONNS must be between"},
		{name: "statement timeout disabled", env: map[string]string{"DB_STATEMENT_TIMEOUT": "0"}},
		{name: "statement timeout at minimum", env: map[string]string{"DB_STATEMENT_TIMEOUT": "100ms"}},
		{name: "statement timeout at maximum", env: map[string]string{"DB_STATEMENT_TIMEOUT": "1h"}},
		{name: "statement timeout below minimum", env: map[string]string{"DB_STATEMENT_TIMEOUT": "99ms"}, wantErr: "config: DB_STATEMENT_TIMEOUT must be between"},
		{name: "statement timeout above maximum", env: map[string]string{"DB_STATEMENT_TIMEOUT": "61m"}, wantErr: "config: DB_STATEMENT_TIMEOUT must be between"},
		{name: "startup timeout at minimum", env: map[string]string{"DB_STARTUP_TIMEOUT": "1s"}},
		{name: "startup timeout at maximum", env: map[string]string{"DB_STARTUP_TIMEOUT": "24h"}},
		{name: "startup timeout below minimum", env: map[string]string{"DB_STARTUP_TIMEOUT": "999ms"}, wantErr: "config: DB_STARTUP_TIMEOUT must be between"},
		{name: "startup timeout above maximum", env: map[string]string{"DB_STARTUP_TIMEOUT": "25h"}, wantErr: "config: DB_STARTUP_TIMEOUT must be between"},
		{name: "body bytes below minimum", env: map[string]string{"MAX_BODY_BYTES": "1023"}, wantErr: "config: MAX_BODY_BYTES must be between"},
		{name: "body bytes at maximum", env: map[string]string{"MAX_BODY_BYTES": "67108864"}},
		{name: "body bytes above maximum", env: map[string]string{"MAX_BODY_BYTES": "67108865"}, wantErr: "config: MAX_BODY_BYTES must be between"},
		{name: "s3 disabled without an endpoint", env: map[string]string{"S3_BUCKET": "b"}},
		{name: "s3 complete", env: map[string]string{"S3_ENDPOINT": "rustfs:9000", "S3_BUCKET": "b", "S3_ACCESS_KEY_ID": "k", "S3_SECRET_ACCESS_KEY": "s", "S3_USE_TLS": "false"}},
		{name: "s3 without bucket", env: map[string]string{"S3_ENDPOINT": "rustfs:9000", "S3_ACCESS_KEY_ID": "k", "S3_SECRET_ACCESS_KEY": "s"}, wantErr: "config: S3_BUCKET, S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY are required when S3_ENDPOINT is set"},
		{name: "s3 without access key", env: map[string]string{"S3_ENDPOINT": "rustfs:9000", "S3_BUCKET": "b", "S3_SECRET_ACCESS_KEY": "s"}, wantErr: "config: S3_BUCKET, S3_ACCESS_KEY_ID"},
		{name: "s3 without secret", env: map[string]string{"S3_ENDPOINT": "rustfs:9000", "S3_BUCKET": "b", "S3_ACCESS_KEY_ID": "k"}, wantErr: "config: S3_BUCKET, S3_ACCESS_KEY_ID"},
		{name: "otlp endpoint http", env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://tempo.observability.svc:4318"}},
		{name: "otlp endpoint https with path", env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "https://otel.example.com/prefix"}},
		{name: "otlp endpoint wrong scheme", env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "ftp://x"}, wantErr: `config: OTEL_EXPORTER_OTLP_ENDPOINT must be an http or https URL, got "ftp://x"`},
		{name: "otlp endpoint without scheme", env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "tempo:4318"}, wantErr: `config: OTEL_EXPORTER_OTLP_ENDPOINT must be an http or https URL, got "tempo:4318"`},
		{name: "worker orchestrator url https", env: map[string]string{"WORKER_ORCHESTRATOR_URL": "https://cello.example.com:8443"}},
		{name: "worker orchestrator url wrong scheme", env: map[string]string{"WORKER_ORCHESTRATOR_URL": "ftp://x"}, wantErr: `config: WORKER_ORCHESTRATOR_URL must be an http or https URL, got "ftp://x"`},
		{name: "worker orchestrator url not a url", env: map[string]string{"WORKER_ORCHESTRATOR_URL": "not a url"}, wantErr: `config: WORKER_ORCHESTRATOR_URL must be an http or https URL, got "not a url"`},
		{name: "autoscale interval at minimum", env: map[string]string{"WORKER_AUTOSCALE_INTERVAL": "1s"}},
		{name: "autoscale interval below minimum", env: map[string]string{"WORKER_AUTOSCALE_INTERVAL": "999ms"}, wantErr: "config: WORKER_AUTOSCALE_INTERVAL must be between"},
		{name: "autoscale interval above maximum", env: map[string]string{"WORKER_AUTOSCALE_INTERVAL": "6m"}, wantErr: "config: WORKER_AUTOSCALE_INTERVAL must be between"},
		{name: "scale down cooldown disabled", env: map[string]string{"WORKER_SCALE_DOWN_COOLDOWN": "0"}},
		{name: "scale down cooldown at maximum", env: map[string]string{"WORKER_SCALE_DOWN_COOLDOWN": "24h"}},
		{name: "scale down cooldown below minimum", env: map[string]string{"WORKER_SCALE_DOWN_COOLDOWN": "500ms"}, wantErr: "config: WORKER_SCALE_DOWN_COOLDOWN must be between"},
		{name: "scale down cooldown above maximum", env: map[string]string{"WORKER_SCALE_DOWN_COOLDOWN": "25h"}, wantErr: "config: WORKER_SCALE_DOWN_COOLDOWN must be between"},
		{name: "job ttl zero", env: map[string]string{"WORKER_JOB_TTL": "0"}},
		{name: "job ttl at maximum", env: map[string]string{"WORKER_JOB_TTL": "168h"}},
		{name: "job ttl below minimum", env: map[string]string{"WORKER_JOB_TTL": "999ms"}, wantErr: "config: WORKER_JOB_TTL must be between"},
		{name: "job ttl above maximum", env: map[string]string{"WORKER_JOB_TTL": "169h"}, wantErr: "config: WORKER_JOB_TTL must be between"},
		{name: "pprof enabled", env: map[string]string{"PPROF_ENABLED": "true"}},
		{name: "pprof disabled", env: map[string]string{"PPROF_ENABLED": "false"}},
		{name: "pprof not a boolean", env: map[string]string{"PPROF_ENABLED": "maybe"}, wantErr: `config: PPROF_ENABLED must be true or false, got "maybe"`},
		{name: "bare tasks not a boolean", env: map[string]string{"DEV_BARE_TASKS": "yes"}, wantErr: `config: DEV_BARE_TASKS must be true or false, got "yes"`},
		{name: "s3 tls not a boolean", env: map[string]string{"S3_USE_TLS": "maybe"}, wantErr: `config: S3_USE_TLS must be true or false, got "maybe"`},
		{name: "payload limit equal to the body limit", env: map[string]string{"MAX_BODY_BYTES": "1048576", "MAX_PAYLOAD_BYTES": "1048576"}},
		{name: "payload limit below the body limit", env: map[string]string{"MAX_BODY_BYTES": "1048576", "MAX_PAYLOAD_BYTES": "1048575"}, wantErr: "config: MAX_PAYLOAD_BYTES must be between 1048576 and 1073741824"},
		{name: "payload limit above maximum", env: map[string]string{"MAX_PAYLOAD_BYTES": "1073741825"}, wantErr: "config: MAX_PAYLOAD_BYTES must be between"},
		{name: "retention disabled", env: map[string]string{"RUN_RETENTION": "0"}},
		{name: "retention at minimum", env: map[string]string{"RUN_RETENTION": "1m"}},
		{name: "retention at maximum", env: map[string]string{"RUN_RETENTION": "87600h"}},
		{name: "retention below minimum", env: map[string]string{"RUN_RETENTION": "59s"}, wantErr: "config: RUN_RETENTION must be between"},
		{name: "retention above maximum", env: map[string]string{"RUN_RETENTION": "87601h"}, wantErr: "config: RUN_RETENTION must be between"},
		{name: "prune interval below minimum", env: map[string]string{"PRUNE_INTERVAL": "999ms"}, wantErr: "config: PRUNE_INTERVAL must be between"},
		{name: "metrics refresh interval at minimum", env: map[string]string{"METRICS_REFRESH_INTERVAL": "1s"}},
		{name: "metrics refresh interval below minimum", env: map[string]string{"METRICS_REFRESH_INTERVAL": "999ms"}, wantErr: "config: METRICS_REFRESH_INTERVAL must be between"},
		{name: "metrics refresh interval above maximum", env: map[string]string{"METRICS_REFRESH_INTERVAL": "61m"}, wantErr: "config: METRICS_REFRESH_INTERVAL must be between"},
		{name: "prune interval above maximum", env: map[string]string{"PRUNE_INTERVAL": "25h"}, wantErr: "config: PRUNE_INTERVAL must be between"},
		{name: "prune batch size zero", env: map[string]string{"PRUNE_BATCH_SIZE": "0"}, wantErr: "config: PRUNE_BATCH_SIZE must be between"},
		{name: "prune batch size at maximum", env: map[string]string{"PRUNE_BATCH_SIZE": "10000"}},
		{name: "prune batch size above maximum", env: map[string]string{"PRUNE_BATCH_SIZE": "10001"}, wantErr: "config: PRUNE_BATCH_SIZE must be between"},
		{name: "http read timeout at minimum", env: map[string]string{"HTTP_READ_TIMEOUT": "1s"}},
		{name: "http read timeout at maximum", env: map[string]string{"HTTP_READ_TIMEOUT": "1h"}},
		{name: "http read timeout below minimum", env: map[string]string{"HTTP_READ_TIMEOUT": "999ms"}, wantErr: "config: HTTP_READ_TIMEOUT must be between"},
		{name: "http read timeout above maximum", env: map[string]string{"HTTP_READ_TIMEOUT": "61m"}, wantErr: "config: HTTP_READ_TIMEOUT must be between"},
		{name: "http write timeout at maximum", env: map[string]string{"HTTP_WRITE_TIMEOUT": "1h"}},
		{name: "http write timeout below minimum", env: map[string]string{"HTTP_WRITE_TIMEOUT": "999ms"}, wantErr: "config: HTTP_WRITE_TIMEOUT must be between"},
		{name: "http write timeout above maximum", env: map[string]string{"HTTP_WRITE_TIMEOUT": "61m"}, wantErr: "config: HTTP_WRITE_TIMEOUT must be between"},
		{name: "http idle timeout at minimum", env: map[string]string{"HTTP_IDLE_TIMEOUT": "1s"}},
		{name: "http idle timeout below minimum", env: map[string]string{"HTTP_IDLE_TIMEOUT": "999ms"}, wantErr: "config: HTTP_IDLE_TIMEOUT must be between"},
		{name: "http idle timeout above maximum", env: map[string]string{"HTTP_IDLE_TIMEOUT": "61m"}, wantErr: "config: HTTP_IDLE_TIMEOUT must be between"},
		{name: "trigger rate limit at minimum", env: map[string]string{"TRIGGER_RATE_LIMIT": "1"}},
		{name: "trigger rate limit at maximum", env: map[string]string{"TRIGGER_RATE_LIMIT": "10000"}},
		{name: "trigger rate limit zero", env: map[string]string{"TRIGGER_RATE_LIMIT": "0"}, wantErr: `config: TRIGGER_RATE_LIMIT must be between 1 and 10000, got "0"`},
		{name: "trigger rate limit above maximum", env: map[string]string{"TRIGGER_RATE_LIMIT": "10001"}, wantErr: "config: TRIGGER_RATE_LIMIT must be between"},
		{name: "trigger rate burst at maximum", env: map[string]string{"TRIGGER_RATE_BURST": "100000"}},
		{name: "trigger rate burst zero", env: map[string]string{"TRIGGER_RATE_BURST": "0"}, wantErr: "config: TRIGGER_RATE_BURST must be between 1 and 100000"},
		{name: "trigger rate burst above maximum", env: map[string]string{"TRIGGER_RATE_BURST": "100001"}, wantErr: "config: TRIGGER_RATE_BURST must be between"},
		{
			name:    "write timeout without room for a held poll",
			env:     map[string]string{"POLL_TIMEOUT": "20s", "HTTP_WRITE_TIMEOUT": "29s"},
			wantErr: "config: HTTP_WRITE_TIMEOUT (29s) must exceed POLL_TIMEOUT (20s) by at least 10s",
		},
		{name: "write timeout with exactly the margin", env: map[string]string{"POLL_TIMEOUT": "20s", "HTTP_WRITE_TIMEOUT": "30s"}},
		{
			name:    "the default write timeout does not fit the longest poll timeout",
			env:     map[string]string{"POLL_TIMEOUT": "5m"},
			wantErr: "config: HTTP_WRITE_TIMEOUT (2m0s) must exceed POLL_TIMEOUT (5m0s) by at least 10s",
		},
		{
			name:    "heartbeat equal to timeout",
			env:     map[string]string{"WORKER_HEARTBEAT_INTERVAL": "30s", "WORKER_TIMEOUT": "30s"},
			wantErr: "config: WORKER_HEARTBEAT_INTERVAL (30s) must be shorter than WORKER_TIMEOUT (30s)",
		},
		{
			name:    "sweep longer than timeout",
			env:     map[string]string{"WORKER_HEARTBEAT_INTERVAL": "1s", "WORKER_TIMEOUT": "4s", "SWEEP_INTERVAL": "5s"},
			wantErr: "config: SWEEP_INTERVAL (5s) must not exceed WORKER_TIMEOUT (4s)",
		},
		{
			name:    "idle above open",
			env:     map[string]string{"DB_MAX_OPEN_CONNS": "4", "DB_MAX_IDLE_CONNS": "5"},
			wantErr: "config: DB_MAX_IDLE_CONNS (5) must not exceed DB_MAX_OPEN_CONNS (4)",
		},
		{name: "shutdown timeout at minimum", env: map[string]string{"SHUTDOWN_TIMEOUT": "21s"}},
		{name: "shutdown timeout at maximum", env: map[string]string{"SHUTDOWN_TIMEOUT": "10m"}},
		{name: "shutdown timeout above maximum", env: map[string]string{"SHUTDOWN_TIMEOUT": "11m"}, wantErr: "config: SHUTDOWN_TIMEOUT must be between"},
		{name: "shutdown timeout below minimum", env: map[string]string{"SHUTDOWN_TIMEOUT": "999ms"}, wantErr: "config: SHUTDOWN_TIMEOUT must be between"},
		{name: "shutdown timeout equal to the poll timeout", env: map[string]string{"SHUTDOWN_TIMEOUT": "20s"}, wantErr: "config: SHUTDOWN_TIMEOUT (20s) must exceed POLL_TIMEOUT (20s)"},
		{name: "shutdown timeout below a longer poll timeout", env: map[string]string{"SHUTDOWN_TIMEOUT": "30s", "POLL_TIMEOUT": "1m", "HTTP_WRITE_TIMEOUT": "2m"}, wantErr: "config: SHUTDOWN_TIMEOUT (30s) must exceed POLL_TIMEOUT (1m0s)"},
		{name: "leader election off", env: map[string]string{"LEADER_ELECTION": "false"}},
		{name: "leader election not a boolean", env: map[string]string{"LEADER_ELECTION": "maybe"}, wantErr: `config: LEADER_ELECTION must be true or false, got "maybe"`},
		{name: "leader election id a subdomain", env: map[string]string{"LEADER_ELECTION_ID": "cello-leader.v1"}},
		{name: "leader election id with uppercase", env: map[string]string{"LEADER_ELECTION_ID": "Cello"}, wantErr: `config: LEADER_ELECTION_ID must be a DNS subdomain, got "Cello"`},
		{name: "leader election id ending in a dash", env: map[string]string{"LEADER_ELECTION_ID": "cello-"}, wantErr: `config: LEADER_ELECTION_ID must be a DNS subdomain, got "cello-"`},
		{name: "leader election id too long", env: map[string]string{"LEADER_ELECTION_ID": strings.Repeat("a", 254)}, wantErr: "config: LEADER_ELECTION_ID must be a DNS subdomain"},
		{name: "lease duration below minimum", env: map[string]string{"LEADER_ELECTION_LEASE_DURATION": "1s"}, wantErr: "config: LEADER_ELECTION_LEASE_DURATION must be between"},
		{name: "lease duration above maximum", env: map[string]string{"LEADER_ELECTION_LEASE_DURATION": "6m", "LEADER_ELECTION_RENEW_DEADLINE": "5m"}, wantErr: "config: LEADER_ELECTION_LEASE_DURATION must be between"},
		{name: "renew deadline below minimum", env: map[string]string{"LEADER_ELECTION_RENEW_DEADLINE": "999ms"}, wantErr: "config: LEADER_ELECTION_RENEW_DEADLINE must be between"},
		{name: "renew deadline above maximum", env: map[string]string{"LEADER_ELECTION_RENEW_DEADLINE": "6m"}, wantErr: "config: LEADER_ELECTION_RENEW_DEADLINE must be between"},
		{name: "retry period below minimum", env: map[string]string{"LEADER_ELECTION_RETRY_PERIOD": "499ms"}, wantErr: "config: LEADER_ELECTION_RETRY_PERIOD must be between"},
		{name: "retry period above maximum", env: map[string]string{"LEADER_ELECTION_RETRY_PERIOD": "61s"}, wantErr: "config: LEADER_ELECTION_RETRY_PERIOD must be between"},
		{
			name:    "renew deadline equal to the lease duration",
			env:     map[string]string{"LEADER_ELECTION_LEASE_DURATION": "10s", "LEADER_ELECTION_RENEW_DEADLINE": "10s"},
			wantErr: "config: LEADER_ELECTION_RENEW_DEADLINE (10s) must be shorter than LEADER_ELECTION_LEASE_DURATION (10s)",
		},
		{
			name:    "renew deadline within the retry jitter",
			env:     map[string]string{"LEADER_ELECTION_RENEW_DEADLINE": "2400ms", "LEADER_ELECTION_RETRY_PERIOD": "2s"},
			wantErr: "config: LEADER_ELECTION_RENEW_DEADLINE (2.4s) must exceed 1.2 × LEADER_ELECTION_RETRY_PERIOD (2s)",
		},
		{name: "renew deadline just above the retry jitter", env: map[string]string{"LEADER_ELECTION_RENEW_DEADLINE": "2500ms", "LEADER_ELECTION_RETRY_PERIOD": "2s"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.env["DATABASE_URL"] = "postgres://x"
			_, err := Load(env(tt.env))
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Load() error = %v", err)
				}
				return
			}
			if err == nil || !strings.HasPrefix(err.Error(), tt.wantErr) {
				t.Fatalf("Load() error = %v, want prefix %q", err, tt.wantErr)
			}
		})
	}
}

func TestLoadDevBareTasks(t *testing.T) {
	for value, want := range map[string]bool{"": false, "false": false, "true": true} {
		cfg, err := Load(env(map[string]string{"DATABASE_URL": "postgres://x", "DEV_BARE_TASKS": value}))
		if err != nil {
			t.Fatalf("DEV_BARE_TASKS=%q: Load() error = %v", value, err)
		}
		if cfg.DevBareTasks != want {
			t.Errorf("DEV_BARE_TASKS=%q: DevBareTasks = %v, want %v", value, cfg.DevBareTasks, want)
		}
	}
}

func TestLoadAuthAudience(t *testing.T) {
	tests := []struct {
		audience string
		want     string
		wantErr  bool
	}{
		{audience: "orchestrator.example", want: "orchestrator.example"},
		{audience: "a b", wantErr: true},
		{audience: "a,b", wantErr: true},
	}
	for _, tt := range tests {
		cfg, err := Load(env(map[string]string{"DATABASE_URL": "postgres://x", "AUTH_AUDIENCE": tt.audience}))
		if (err != nil) != tt.wantErr {
			t.Fatalf("AUTH_AUDIENCE=%q: Load() error = %v, wantErr %v", tt.audience, err, tt.wantErr)
		}
		if !tt.wantErr && cfg.AuthAudience != tt.want {
			t.Errorf("AUTH_AUDIENCE=%q: AuthAudience = %q, want %q", tt.audience, cfg.AuthAudience, tt.want)
		}
	}
}

func TestLoadPrincipalLists(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    []string
		wantErr string
	}{
		{name: "unset", value: "", want: nil},
		{name: "one entry", value: "cello-dev/developer", want: []string{"cello-dev/developer"}},
		{name: "whitespace is trimmed", value: " a/b , c/d.e ", want: []string{"a/b", "c/d.e"}},
		{name: "empty entry", value: "a/b,,c/d", wantErr: `entry "" must be namespace/name`},
		{name: "trailing comma", value: "a/b,", wantErr: `entry "" must be namespace/name`},
		{name: "no namespace", value: "developer", wantErr: `entry "developer" must be namespace/name`},
		{name: "uppercase", value: "Team/api", wantErr: `entry "Team/api" must be namespace/name`},
		{name: "extra slash", value: "a/b/c", wantErr: `entry "a/b/c" must be namespace/name`},
		{name: "namespace with a dot", value: "a.b/c", wantErr: `entry "a.b/c" must be namespace/name`},
		{name: "overlong namespace", value: strings.Repeat("a", 64) + "/b", wantErr: "must be namespace/name"},
	}
	for _, name := range []string{"AUTH_CLUSTER_PRINCIPALS", "AUTH_PAYLOAD_PRINCIPALS"} {
		for _, tt := range tests {
			t.Run(name+"/"+tt.name, func(t *testing.T) {
				cfg, err := Load(env(map[string]string{"DATABASE_URL": "postgres://x", name: tt.value}))
				if tt.wantErr != "" {
					if err == nil || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), tt.wantErr) {
						t.Fatalf("Load() error = %v, want it to name %s and contain %q", err, name, tt.wantErr)
					}
					return
				}
				if err != nil {
					t.Fatalf("Load() error = %v", err)
				}
				got := map[string][]string{"AUTH_CLUSTER_PRINCIPALS": cfg.AuthClusterPrincipals, "AUTH_PAYLOAD_PRINCIPALS": cfg.AuthPayloadPrincipals}[name]
				if !slices.Equal(got, tt.want) {
					t.Errorf("%s = %q, want %q", name, got, tt.want)
				}
			})
		}
	}
}
