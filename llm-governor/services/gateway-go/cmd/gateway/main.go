package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/middleware"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/routes"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/config"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/openai"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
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

func newServer(cfg config.Config, logger *slog.Logger) (*http.Server, error) {
	reg, err := buildRegistry(cfg)
	if err != nil {
		return nil, err
	}
	gov, err := buildGovernance(logger)
	if err != nil {
		return nil, err
	}
	engOpts := engine.Options{
		Resolver:         reg,
		RequestTimeout:   cfg.RequestTimeout,
		MaxInflight:      cfg.MaxInflight,
		QueueWaitTimeout: cfg.QueueWaitTimeout,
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
	srv := &http.Server{
		Addr:         cfg.Addr,
		Handler:      routes.New(routes.Options{Logger: logger, MaxBodyBytes: cfg.MaxBodyBytes, Registry: reg, Engine: eng, Governance: gov, AdminAuth: adminAuth}),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		IdleTimeout:  cfg.IdleTimeout,
	}
	if gov != nil {
		srv.RegisterOnShutdown(func() { _ = gov.Close() })
	}
	return srv, nil
}

func buildGovernance(logger *slog.Logger) (*pipeline.Pipeline, error) {
	tenantsPath := strings.TrimSpace(os.Getenv(authorization.EnvTenantsPath))
	pricingPath := strings.TrimSpace(os.Getenv(pricing.EnvPricingPath))
	policyPath := strings.TrimSpace(os.Getenv(routing.EnvPolicyPath))
	if tenantsPath == "" && pricingPath == "" && policyPath == "" {
		return nil, nil
	}
	return pipeline.BuildFromEnv(logger)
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
	srv, err := newServer(cfg, logger)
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
