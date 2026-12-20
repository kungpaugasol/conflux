package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5/pgxpool"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/handlers"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/middleware"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/routes"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/ledger"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/config"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/openai"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/traces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
	workfloweval "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/evaluation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/optimization"
	workflowtelemetry "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/telemetry"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		os.Exit(healthcheck())
	}

	cfg, err := config.Load()
	if err != nil {
		slog.Error("invalid configuration", "err", err)
		os.Exit(1)
	}

	logger := newLogger(cfg.LogLevel)
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		logger.Error("listen error", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := serve(ctx, ln, cfg, logger); err != nil {
		logger.Error("gateway error", "err", err)
		os.Exit(1)
	}
}

func newServer(cfg config.Config, logger *slog.Logger, sink pipeline.DecisionSink, auditAdmin handlers.AuditAdmin, telemetry *metrics.Telemetry, tracer *traces.Tracer) (*http.Server, error) {
	reg, err := buildRegistry(cfg)
	if err != nil {
		return nil, err
	}
	var workflowEvictor workflow.Evictor
	if dsn := strings.TrimSpace(cfg.Observability.PostgresDSN); dsn != "" {
		if ev, evErr := workflow.NewPostgresEvictor(dsn); evErr != nil {
			logger.Warn("workflow postgres eviction disabled", "err", evErr)
		} else {
			workflowEvictor = ev
		}
	}
	workflowOpts := workflow.OptionsFromEnv()
	workflowOpts.Evictor = workflowEvictor
	if telemetry != nil {
		workflowOpts.Metrics = workflowtelemetry.NewWorkflowMetrics(telemetry.Registry())
	}
	workflowService := workflow.NewService(workflowOpts)
	workflowSink := workflow.NewPublisher(workflowService, sink, logger)
	gov, err := buildGovernance(logger, workflowSink, telemetry, tracer)
	if err != nil {
		return nil, err
	}
	var workflowTenants authorization.TenantStore
	if gov != nil {
		workflowTenants = gov.TenantStore()
	}
	if workflowTenants == nil {
		if store, storeErr := authorization.LoadFromEnv(authorization.WithLogger(logger)); storeErr == nil {
			workflowTenants = store
		}
	}
	workflowAnalyzer, analyErr := workflow.NewGRPCAnalyzerFromEnv()
	if analyErr != nil {
		logger.Warn("workflow analyzer disabled", "err", analyErr)
	}
	engOpts := engine.Options{
		Resolver:         reg,
		RequestTimeout:   cfg.RequestTimeout,
		MaxInflight:      cfg.MaxInflight,
		QueueWaitTimeout: cfg.QueueWaitTimeout,
		Observer:         &metrics.EngineObserver{Telemetry: telemetry},
		ProviderDuration: metrics.RecordProviderDuration,
		Tracer:           tracer,
		Logger:           logger,
	}
	if gov != nil {
		engOpts.Governance = gov
	}
	eng, err := engine.New(engOpts)
	if err != nil {
		return nil, err
	}
	adminAuth := middleware.NewAdminAuthenticator(cfg.Admin.KeyHashes)
	workflowHandlers := handlers.NewWorkflowHandlers(workflowService, workflowAnalyzer, workflowTenants, logger, cfg.MaxBodyBytes)
	if emitter, ok := sink.(interface{ EmitEvent(events.Event) error }); ok {
		workflowHandlers.SetAuditEmitter(emitter)
	}
	if snapshotter, ok := auditAdmin.(interface {
		SnapshotConfig(context.Context, string, []byte) (string, error)
	}); ok {
		workflowHandlers.SetSnapshotStore(snapshotter)
	}
	if poolProvider, ok := workflowEvictor.(interface{ Pool() *pgxpool.Pool }); ok {
		if store := optimization.NewPostgresStore(poolProvider.Pool()); store != nil {
			workflowHandlers.SetPersistentStore(store)
			workflowHandlers.SetSnapshotStore(store)
		}
		if evalStore := workfloweval.NewPostgresStore(poolProvider.Pool()); evalStore != nil {
			workflowHandlers.SetEvaluationStore(evalStore)
		}
	}
	srv := &http.Server{
		Addr:         cfg.Addr,
		Handler:      routes.New(routes.Options{Logger: logger, MaxBodyBytes: cfg.MaxBodyBytes, Registry: reg, Engine: eng, Governance: gov, AuditAdmin: auditAdmin, AdminAuth: adminAuth, Telemetry: telemetry, Tracer: tracer, Workflows: workflowHandlers}),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		IdleTimeout:  cfg.IdleTimeout,
	}
	if gov != nil {
		srv.RegisterOnShutdown(func() { _ = gov.Close() })
	}
	srv.RegisterOnShutdown(func() {
		if workflowAnalyzer != nil {
			_ = workflowAnalyzer.Close()
		}
		if closer, ok := workflowEvictor.(interface{ Close() }); ok && closer != nil {
			closer.Close()
		}
	})
	return srv, nil
}

func buildGovernance(logger *slog.Logger, sink pipeline.DecisionSink, telemetry *metrics.Telemetry, tracer *traces.Tracer) (*pipeline.Pipeline, error) {
	tenantsPath := strings.TrimSpace(os.Getenv(authorization.EnvTenantsPath))
	pricingPath := strings.TrimSpace(os.Getenv(pricing.EnvPricingPath))
	policyPath := strings.TrimSpace(os.Getenv(routing.EnvPolicyPath))
	if tenantsPath == "" && pricingPath == "" && policyPath == "" {
		return nil, nil
	}
	return pipeline.BuildFromEnvWithOptions(logger, pipeline.BuildOptions{Sink: sink, Telemetry: telemetry, Tracer: tracer})
}

type runtimeObservability struct {
	sink       *events.Sink
	store      *persistence.PostgresStore
	recorder   *persistence.Recorder
	anchorSink ledger.AnchorSink
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

type auditAdminAdapter struct {
	store *persistence.PostgresStore
}

func (a auditAdminAdapter) SnapshotConfig(ctx context.Context, kind string, body []byte) (string, error) {
	return a.store.SnapshotConfig(ctx, kind, body)
}

func (a auditAdminAdapter) AuditStatus(ctx context.Context, tenant string) (handlers.AuditStatusResponse, error) {
	status, err := a.store.AuditStatus(ctx, tenant)
	if err != nil {
		return handlers.AuditStatusResponse{}, err
	}
	resp := handlers.AuditStatusResponse{
		Tenant:             status.Tenant,
		HeadSeq:            status.HeadSeq,
		LastCheckpointTime: status.LastCheckpointTime,
		LastCheckpointSeq:  status.LastCheckpointSeq,
	}
	if status.LastVerification != nil {
		resp.LastVerification = &handlers.AuditVerificationStatus{
			VerifiedAt:  status.LastVerification.VerifiedAt,
			Passed:      status.LastVerification.Passed,
			FirstBadSeq: status.LastVerification.FirstBadSeq,
			Reason:      status.LastVerification.Reason,
		}
	}
	return resp, nil
}

func (o *runtimeObservability) auditAdmin() handlers.AuditAdmin {
	if o == nil || o.store == nil {
		return nil
	}
	return auditAdminAdapter{store: o.store}
}

func (o *runtimeObservability) decisionSink() pipeline.DecisionSink {
	if o == nil || o.recorder == nil {
		return nil
	}
	return o.recorder
}

func (o *runtimeObservability) Close() {
	if o == nil {
		return
	}
	if o.cancel != nil {
		o.cancel()
	}
	o.wg.Wait()
	if o.sink != nil {
		_ = o.sink.Close()
	}
	if o.anchorSink != nil {
		_ = o.anchorSink.Close()
	}
	if o.store != nil {
		o.store.Close()
	}
}

func startObservability(parent context.Context, cfg config.Config, logger *slog.Logger, telemetry *metrics.Telemetry) (*runtimeObservability, error) {
	obsCfg := cfg.Observability
	if strings.TrimSpace(obsCfg.WALDir) == "" {
		obsCfg.WALDir = config.DefaultAuditWALDir
	}
	wal, err := events.OpenWAL(events.WALOptions{
		Dir:      obsCfg.WALDir,
		MaxBytes: obsCfg.WALMaxBytes,
	})
	if err != nil {
		return nil, err
	}
	logger.Info("audit WAL ready", "wal_dir", wal.Dir(), "wal_max_bytes", obsCfg.WALMaxBytes)
	var metricsRegistry metrics.Counter
	if telemetry != nil {
		metricsRegistry = telemetry
	} else {
		metricsRegistry = metrics.NewMemoryRegistry()
	}
	sink, err := events.NewSink(events.SinkOptions{
		WAL:           wal,
		QueueSize:     obsCfg.QueueSize,
		FailureMode:   events.FailureMode(obsCfg.FailureMode),
		FsyncInterval: obsCfg.FsyncInterval,
		Logger:        logger,
		Metrics:       metricsRegistry,
	})
	if err != nil {
		_ = wal.Close()
		return nil, err
	}
	obsCtx, cancel := context.WithCancel(parent)
	obs := &runtimeObservability{sink: sink, cancel: cancel}
	obs.recorder = persistence.NewRecorder(persistence.RecorderOptions{
		Sink:         sink,
		GatewayBuild: obsCfg.GatewayBuild,
		Logger:       logger,
	})
	if strings.TrimSpace(obsCfg.PostgresDSN) != "" {
		store, storeErr := persistence.NewPostgresStore(obsCfg.PostgresDSN)
		if storeErr != nil {
			logger.Warn("audit postgres disabled", "err", storeErr)
		} else {
			obs.store = store
			snapshotCtx, snapshotCancel := context.WithTimeout(context.Background(), 2*time.Second)
			if snapErr := store.SnapshotConfigFiles(snapshotCtx,
				strings.TrimSpace(os.Getenv(routing.EnvPolicyPath)),
				strings.TrimSpace(os.Getenv(pricing.EnvPricingPath)),
			); snapErr != nil {
				logger.Warn("config snapshot skipped", "err", snapErr)
			}
			snapshotCancel()
			shipper, shipErr := events.NewShipper(events.ShipperOptions{
				WAL:      wal,
				Inserter: store,
				Logger:   logger,
			})
			if shipErr != nil {
				logger.Warn("event shipper disabled", "err", shipErr)
			} else {
				obs.wg.Add(1)
				go func() {
					defer obs.wg.Done()
					shipper.Run(obsCtx)
				}()
			}
			pm, pmErr := persistence.NewPartitionManager(store.Pool(), persistence.PartitionManagerOptions{
				EventRetentionDays: obsCfg.EventRetentionDays,
				AuditRetentionDays: obsCfg.AuditRetentionDays,
				Logger:             logger,
			})
			if pmErr == nil {
				obs.wg.Add(1)
				go func() {
					defer obs.wg.Done()
					pm.Run(obsCtx)
				}()
			}
			if strings.TrimSpace(obsCfg.SigningKeyPath) != "" {
				signer, signErr := ledger.LoadSignerFromFile(obsCfg.SigningKeyPath, "")
				if signErr != nil {
					logger.Warn("audit signing key unavailable", "err", signErr)
				} else {
					var anchorSink ledger.AnchorSink
					if obsCfg.AnchorSink == "file" {
						anchorSink, signErr = ledger.NewFileAnchorSink(obsCfg.AnchorFilePath)
					} else {
						anchorSink = ledger.NewStdoutAnchorSink()
					}
					if signErr != nil {
						logger.Warn("audit anchor sink unavailable", "err", signErr)
					} else {
						obs.anchorSink = anchorSink
						obs.wg.Add(1)
						go func() {
							defer obs.wg.Done()
							store.RunCheckpointLoop(obsCtx, signer, obsCfg.CheckpointEveryEntries, obsCfg.CheckpointInterval, time.Second, logger)
						}()
						obs.wg.Add(1)
						go func() {
							defer obs.wg.Done()
							store.RunAnchorLoop(obsCtx, signer, anchorSink, obsCfg.AnchorInterval, logger)
						}()
					}
				}
			}
		}
	}
	return obs, nil
}

func buildRegistry(cfg config.Config) (*registry.Registry, error) {
	if len(cfg.Providers) == 0 && len(cfg.ModelMap) == 0 {
		providers := map[string]interfaces.Provider{"mock": mock.New(mock.Config{Name: "mock"})}
		models := map[string]string{
			"mock-gpt-4o":      "mock",
			"mock-gpt-4o-mini": "mock",
		}
		return registry.New(providers, models)
	}
	providers := make(map[string]interfaces.Provider, len(cfg.Providers)+1)
	for name, providerCfg := range cfg.Providers {
		if name == "mock" {
			providers[name] = mock.New(mock.Config{Name: name})
			continue
		}
		provider, err := openai.New(openai.Config{
			Name:    name,
			BaseURL: providerCfg.BaseURL,
			APIKey:  providerCfg.APIKey,
			Timeout: providerCfg.Timeout,
		})
		if err != nil {
			return nil, err
		}
		providers[name] = provider
	}
	for _, target := range cfg.ModelMap {
		if target == "mock" {
			if _, ok := providers["mock"]; !ok {
				providers["mock"] = mock.New(mock.Config{Name: "mock"})
			}
		}
	}
	return registry.New(providers, cfg.ModelMap)
}

func serve(ctx context.Context, ln net.Listener, cfg config.Config, logger *slog.Logger) error {
	metricsCfg, err := metrics.LoadConfigFromEnv()
	if err != nil {
		return err
	}
	telemetry, err := metrics.New(metricsCfg)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = telemetry.Shutdown(shutdownCtx)
	}()
	tracesCfg, err := traces.LoadConfigFromEnv()
	if err != nil {
		return err
	}
	traceProvider, err := traces.NewProvider(ctx, tracesCfg)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = traceProvider.Shutdown(shutdownCtx)
	}()
	var obs *runtimeObservability
	if strings.TrimSpace(cfg.Observability.WALDir) != "" {
		obs, err = startObservability(ctx, cfg, logger, telemetry)
		if err != nil {
			return err
		}
		defer obs.Close()
	}
	srv, err := newServer(cfg, logger, obs.decisionSink(), obs.auditAdmin(), telemetry, traceProvider.Tracer())
	if err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	logger.Info("gateway listening",
		"addr", ln.Addr().String(),
		"intelligence_grpc_addr", cfg.IntelligenceGRPCAddr,
	)

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			_ = srv.Close()
			return fmt.Errorf("shutdown: %w", err)
		}
		if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func newLogger(level string) *slog.Logger {
	var slogLevel slog.Level
	switch level {
	case "debug":
		slogLevel = slog.LevelDebug
	case "warn":
		slogLevel = slog.LevelWarn
	case "error":
		slogLevel = slog.LevelError
	default:
		slogLevel = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slogLevel}))
}

func healthcheck() int {
	cfg, err := config.Load()
	if err != nil {
		return 1
	}
	base := cfg.Addr
	if strings.HasPrefix(base, ":") {
		base = "localhost" + base
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + base + "/healthz")
	if err != nil {
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return 0
	}
	return 1
}
