// Package app is the composition root: it parses the subcommand, loads
// configuration, builds dependencies and wires modules together.
package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	authenticationv1client "k8s.io/client-go/kubernetes/typed/authentication/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/cellodotdev/cello/api/v1alpha1"
	"github.com/cellodotdev/cello/internal/audit"
	"github.com/cellodotdev/cello/internal/health"
	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/backoff"
	"github.com/cellodotdev/cello/internal/platform/config"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
	"github.com/cellodotdev/cello/internal/platform/logx"
	"github.com/cellodotdev/cello/internal/platform/metricsx"
	"github.com/cellodotdev/cello/internal/platform/objectstore"
	"github.com/cellodotdev/cello/internal/platform/ratelimit"
	"github.com/cellodotdev/cello/internal/platform/tracing"
	"github.com/cellodotdev/cello/internal/workers"
)

var errUsage = errors.New("usage: orchestrator [serve | migrate up|down|status]")

// Run executes the orchestrator subcommand named by args. It blocks until ctx is
// cancelled (serve) or the command finishes (migrate).
func Run(ctx context.Context, args []string, getenv func(string) string, stdout io.Writer) error {
	var migrateCmd string
	switch {
	case len(args) == 0 || args[0] == "serve":
	case args[0] == "migrate" && len(args) == 2:
		migrateCmd = args[1]
	default:
		return errUsage
	}

	cfg, err := config.Load(getenv)
	if err != nil {
		return err
	}
	log := slog.New(logx.NewHandler(slog.NewJSONHandler(stdout, &slog.HandlerOptions{Level: cfg.LogLevel})))

	if migrateCmd != "" {
		// Migrations may build indexes that take longer than any request: only the server's pool is bounded. A CLI run
		// fails fast on an unreachable database: one ping, 5 s.
		db, err := database.Open(ctx, cfg.DatabaseURL, database.Pool{MaxOpen: cfg.DBMaxOpenConns, MaxIdle: cfg.DBMaxIdleConns})
		if err != nil {
			return err
		}
		defer db.Close()
		return database.Migrate(ctx, db, migrateCmd, stdout)
	}

	db, err := database.NewPool(cfg.DatabaseURL, database.Pool{MaxOpen: cfg.DBMaxOpenConns, MaxIdle: cfg.DBMaxIdleConns, StatementTimeout: cfg.DBStatementTimeout})
	if err != nil {
		return err
	}
	defer db.Close()

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("app: listen: %w", err)
	}
	limits := httpx.ServerLimits{ReadTimeout: cfg.HTTPReadTimeout, WriteTimeout: cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout}
	wait := database.Wait{
		Timeout: cfg.DBStartupTimeout,
		Backoff: backoff.Policy{Base: startupBackoffBase, Max: startupBackoffMax, Jitter: startupJitter},
	}
	if err := awaitDatabase(ctx, log, ln, limits, db, wait); err != nil {
		if ctx.Err() != nil {
			return nil // shut down while waiting: a normal stop
		}
		return err
	}
	return serve(ctx, log, cfg, db, limits)
}

// The Lease is the leader election lock; the Events are its leader-change records. The chart renders both rules as a
// Role in the release namespace.
// +kubebuilder:rbac:groups=coordination.k8s.io,namespace=cello,resources=leases,verbs=get;create;update;patch
// +kubebuilder:rbac:groups="",namespace=cello,resources=events,verbs=create;patch

func serve(ctx context.Context, log *slog.Logger, cfg config.Config, db *sql.DB, limits httpx.ServerLimits) error {
	ctrl.SetLogger(logr.FromSlogHandler(log.Handler()))

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return fmt.Errorf("app: scheme: %w", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("app: scheme: %w", err)
	}

	restCfg, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("app: kube config: %w", err)
	}
	reviews, err := authenticationv1client.NewForConfig(restCfg)
	if err != nil {
		return fmt.Errorf("app: token review client: %w", err)
	}
	verifier := authn.WithGrants(
		authn.NewCache(tokenReviewVerifier{reviews: reviews.TokenReviews(), audience: cfg.AuthAudience}, tokenCacheTTL, time.Now),
		authn.Grants{ClusterWide: cfg.AuthClusterPrincipals, PayloadReaders: cfg.AuthPayloadPrincipals})
	// With leader election on, the controller, engine, reaper, pruners, autoscaler, stage status syncer, metrics
	// refreshers and run listener run on the leader only; the API, probes, metrics server and task listener run on every
	// replica.
	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                  scheme,
		LeaderElection:          cfg.LeaderElection,
		LeaderElectionID:        cfg.LeaderElectionID,
		LeaderElectionNamespace: cfg.LeaderElectionNamespace,
		LeaseDuration:           &cfg.LeaseDuration,
		RenewDeadline:           &cfg.RenewDeadline,
		RetryPeriod:             &cfg.RetryPeriod,
		// Run returns right after the manager stops, which releasing the Lease on cancel requires: the next leader
		// takes over at once instead of after the lease duration.
		LeaderElectionReleaseOnCancel: true,
		// The HTTP server's own drain deadline (SHUTDOWN_TIMEOUT) fires first; this bounds everything else.
		GracefulShutdownTimeout: ptr(cfg.ShutdownTimeout + 5*time.Second),
		Metrics:                 metricsserver.Options{BindAddress: cfg.MetricsAddr, ExtraHandlers: metricsHandlers(cfg)},
		// Only the objects created for managed workers are cached; foreign Deployments stay invisible.
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&appsv1.Deployment{}: {Label: pipelines.ManagedWorkerSelector()},
			&corev1.Pod{}:        {Label: pipelines.ManagedWorkerSelector()},
			&batchv1.Job{}:       {Label: pipelines.ManagedWorkerSelector()},
		}},
	})
	if err != nil {
		return fmt.Errorf("app: manager: %w", err)
	}

	// Object storage is optional: without it every payload stays inline and the nil interfaces switch the
	// claim-check paths off. A nil *objectstore.Client must not be stored in an interface.
	var runPayloads pipelines.PayloadStore
	var taskPayloads workers.PayloadStore
	if cfg.S3Endpoint != "" {
		objects, err := objectstore.New(objectstore.Config{
			Endpoint: cfg.S3Endpoint, Bucket: cfg.S3Bucket, AccessKeyID: cfg.S3AccessKeyID,
			SecretAccessKey: cfg.S3SecretAccessKey, Region: cfg.S3Region, UseTLS: cfg.S3UseTLS,
		})
		if err != nil {
			return fmt.Errorf("app: object storage: %w", err)
		}
		runPayloads, taskPayloads = objects, objects
	}

	rec, err := tracing.New(ctx, tracing.Config{Endpoint: cfg.OTLPEndpoint, ServiceName: "cello-orchestrator", ServiceVersion: buildVersion()}, log)
	if err != nil {
		return fmt.Errorf("app: tracing: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := rec.Shutdown(shutdownCtx); err != nil {
			log.Warn("flush traces failed", "error", err)
		}
	}()

	m := newMetrics(metrics.Registry, db)
	pm, wm, cm, hm, dbm := m.Pipelines, m.Workers, m.Collectors, m.HTTP, m.DB

	store := pipelines.NewStore(db, time.Now)
	workerSettings := pipelines.WorkerSettings{OrchestratorURL: cfg.WorkerOrchestratorURL, TokenAudience: cfg.AuthAudience}
	if err := pipelines.NewReconciler(mgr.GetClient(), store, pm, workerSettings).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("app: pipelines controller: %w", err)
	}

	workerStore := workers.NewStore(db, time.Now, cfg.MaxAttempts, workers.Observer{Metrics: wm, Log: log, Spans: rec}, runEvents{store: store})
	queue := stageQueue{store: workerStore}
	scaler := pipelines.NewAutoscaler(pipelines.AutoscalerConfig{
		Client: mgr.GetClient(), Demand: queue, Interval: cfg.WorkerAutoscaleInterval, Cooldown: cfg.WorkerScaleDownCooldown,
		Now: time.Now, Metrics: pm, Log: log,
		Workers: workerSettings, JobTTL: cfg.WorkerJobTTL,
	})
	if err := mgr.Add(scaler); err != nil {
		return fmt.Errorf("app: add worker autoscaler: %w", err)
	}

	waker := workers.NewWaker()
	// An enqueue wakes the autoscaler too, so that a queued task scales its stage up at once.
	taskListener := database.NewListener(cfg.DatabaseURL, workers.NotifyChannel, log, func() { waker.Wake(); scaler.Wake() }, dbm)
	schema, err := database.NewSchema(db)
	if err != nil {
		return fmt.Errorf("app: schema: %w", err)
	}
	mux := http.NewServeMux()
	// Only the task listener is a readiness check: the run listener works on the leader only, so every other
	// replica would be unready.
	health.Routes(mux, []health.Check{health.Database(db), health.Listening("task_listener", taskListener), health.Schema(schema)}, log)

	timing := workers.Timing{
		HeartbeatInterval: cfg.HeartbeatInterval,
		WorkerTimeout:     cfg.WorkerTimeout,
		PollTimeout:       cfg.PollTimeout,
		RecheckInterval:   cfg.PollRecheckInterval,
		SweepInterval:     cfg.SweepInterval,
	}
	auditStore := audit.NewStore(db)
	recorder := &auditx.Recorder{Sink: auditStore, Log: log}
	pipelines.Routes(mux, pipelines.Deps{
		Pipelines:       store,
		Runs:            store,
		Trigger:         store,
		Control:         store,
		Tasks:           queue,
		TaskReader:      queue,
		Queues:          queue,
		Events:          store,
		MaxBodyBytes:    cfg.MaxBodyBytes,
		Payloads:        runPayloads,
		MaxPayloadBytes: cfg.MaxPayloadBytes,
		Metrics:         pm,
		Spans:           rec,
		Audit:           recorder,
		TriggerLimit:    ratelimit.New(cfg.TriggerRateLimit, cfg.TriggerRateBurst, time.Now),
		Log:             log,
	})
	workers.Routes(mux, workers.Deps{
		Registry:        workerStore,
		Queue:           workerStore,
		Waker:           waker,
		Timing:          timing,
		MaxBodyBytes:    cfg.MaxBodyBytes,
		Payloads:        taskPayloads,
		MaxPayloadBytes: cfg.MaxPayloadBytes,
		Metrics:         wm,
		BareTasks:       cfg.DevBareTasks,
		Audit:           recorder,
		Log:             log,
	})
	audit.Routes(mux, audit.Deps{Records: auditStore, Log: log})

	srv := httpx.NewServer(cfg.HTTPAddr, httpx.RequestID(httpx.RequestLogger(log, hm.Middleware(authenticate(verifier, log, mux)))),
		limits)
	// Shutdown stops the waker: held polls (and any later one) answer 503 shutting_down, so that they neither outlive the
	// shutdown deadline in httpServer.Start nor are the reason the drain runs out of time.
	srv.RegisterOnShutdown(waker.Stop)
	if err := mgr.Add(httpServer{srv: srv, log: log, shutdownTimeout: cfg.ShutdownTimeout}); err != nil {
		return fmt.Errorf("app: add http server: %w", err)
	}
	if err := mgr.Add(audit.NewPruner(auditStore, cfg.RunRetention, cfg.PruneInterval, cfg.PruneBatchSize, time.Now, log)); err != nil {
		return fmt.Errorf("app: add audit pruner: %w", err)
	}
	if err := mgr.Add(workers.NewReaper(workerStore, timing, cfg.RunRetention, cfg.PruneBatchSize, time.Now, log)); err != nil {
		return fmt.Errorf("app: add worker reaper: %w", err)
	}
	engine := pipelines.NewEngine(pipelines.EngineConfig{
		Runs: store, Queue: queue, Payloads: runPayloads, InlineLimit: cfg.MaxBodyBytes,
		Interval: cfg.EngineInterval, Now: time.Now, Metrics: pm, Spans: rec, Log: log,
	})
	if err := mgr.Add(engine); err != nil {
		return fmt.Errorf("app: add run engine: %w", err)
	}
	runStats := metricsx.NewRefresher(cm, metricsx.CollectorRuns, cfg.MetricsRefreshInterval, time.Now, log, func(ctx context.Context) error {
		return pm.Refresh(ctx, store)
	})
	if err := mgr.Add(runStats); err != nil {
		return fmt.Errorf("app: add run metrics refresher: %w", err)
	}
	queueStats := metricsx.NewRefresher(cm, metricsx.CollectorQueue, cfg.MetricsRefreshInterval, time.Now, log, func(ctx context.Context) error {
		return wm.Refresh(ctx, workerStore)
	})
	if err := mgr.Add(queueStats); err != nil {
		return fmt.Errorf("app: add queue metrics refresher: %w", err)
	}
	pruner := pipelines.NewPruner(store, queue, runPayloads, cfg.RunRetention, cfg.PruneInterval, cfg.PruneBatchSize, time.Now, log)
	if err := mgr.Add(pruner); err != nil {
		return fmt.Errorf("app: add run pruner: %w", err)
	}
	stageStatus := pipelines.NewStageStatusSyncer(mgr.GetClient(), queue, cfg.SweepInterval, log)
	if err := mgr.Add(stageStatus); err != nil {
		return fmt.Errorf("app: add stage status syncer: %w", err)
	}
	// Leader only (the default for a plain RunnableFunc): it wakes the engine, which runs on the leader.
	runListener := database.NewListener(cfg.DatabaseURL, workers.RunNotifyChannel, log, engine.Wake, dbm)
	if err := mgr.Add(manager.RunnableFunc(runListener.Run)); err != nil {
		return fmt.Errorf("app: add run listener: %w", err)
	}
	if err := mgr.Add(everyReplica(taskListener.Run)); err != nil {
		return fmt.Errorf("app: add task listener: %w", err)
	}
	return mgr.Start(ctx)
}

func ptr[T any](v T) *T { return &v }

// httpServer runs an http.Server as a controller-runtime manager Runnable.
type httpServer struct {
	srv             *http.Server
	log             *slog.Logger
	shutdownTimeout time.Duration
}

// Start serves until ctx is cancelled, then shuts down gracefully.
func (s httpServer) Start(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		if err := s.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	s.log.InfoContext(ctx, "orchestrator listening", "addr", s.srv.Addr)

	select {
	case err := <-errCh:
		return fmt.Errorf("app: serve: %w", err)
	case <-ctx.Done():
	}

	// ctx is already cancelled; shutdown needs its own deadline. Held polls were answered 503 when Shutdown started
	// (RegisterOnShutdown stops the waker), so the wait is for results, heartbeats and uploads in flight.
	s.log.InfoContext(ctx, "draining http server", "timeout_seconds", s.shutdownTimeout.Seconds())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
	defer cancel()
	if err := s.srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("app: shutdown: %w", err)
	}
	return nil
}

// NeedLeaderElection reports false so the API serves on every replica once leader election is enabled.
func (httpServer) NeedLeaderElection() bool { return false }

// everyReplica is a manager Runnable that runs on every replica, leader or not.
type everyReplica func(ctx context.Context) error

// Start runs f until it returns.
func (f everyReplica) Start(ctx context.Context) error { return f(ctx) }

// NeedLeaderElection reports false so f runs on every replica.
func (everyReplica) NeedLeaderElection() bool { return false }
