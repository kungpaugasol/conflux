// Package routes wires gateway HTTP handlers and middleware.
package routes

import (
	"log/slog"
	"net/http"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/handlers"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/middleware"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/traces"
)

// Options configures the gateway router.
type Options struct {
	Logger        *slog.Logger
	MaxBodyBytes  int64
	ReadyCheckers []handlers.Checker
	Registry      *registry.Registry
	Engine        *engine.Engine
	Governance    *pipeline.Pipeline
	CacheAdmin    handlers.CacheAdmin
	AuditAdmin    handlers.AuditAdmin
	AdminAuth     *middleware.AdminAuthenticator
	Telemetry     *metrics.Telemetry
	Tracer        *traces.Tracer
}

// New builds the gateway HTTP handler with all routes and middleware.
func New(opts Options) http.Handler {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handlers.Healthz)
	mux.HandleFunc("/healthz", methodNotAllowed(http.MethodGet))
	mux.HandleFunc("GET /readyz", handlers.Readyz(opts.ReadyCheckers))
	mux.HandleFunc("/readyz", methodNotAllowed(http.MethodGet))
	metricsHandler := opts.Telemetry.Handler()
	mux.Handle("GET /metrics", metricsHandler)
	mux.HandleFunc("/metrics", methodNotAllowed(http.MethodGet))
	modelsHandler := handlers.Models
	if opts.Registry != nil {
		modelsHandler = handlers.ModelsWithRegistry(opts.Registry)
	}
	engineForChat := opts.Engine
	if engineForChat == nil && opts.Governance != nil && opts.Registry != nil {
		engOpts := engine.Options{Resolver: opts.Registry, Logger: logger}
		engOpts.Governance = opts.Governance
		if eng, err := engine.New(engOpts); err == nil {
			engineForChat = eng
		}
	}
	chatHandler := handlers.NewChat(handlers.ChatOptions{Engine: engineForChat, Registry: opts.Registry, Governance: opts.Governance, Logger: logger})
	mux.HandleFunc("GET /v1/models", modelsHandler)
	mux.HandleFunc("/v1/models", methodNotAllowed(http.MethodGet))
	mux.HandleFunc("POST /v1/chat/completions", chatHandler)
	mux.HandleFunc("/v1/chat/completions", methodNotAllowed(http.MethodPost))
	if opts.Governance != nil {
		mux.HandleFunc("POST /admin/policy/evaluate", handlers.PolicyEvaluate(opts.Governance))
		mux.HandleFunc("/admin/policy/evaluate", methodNotAllowed(http.MethodPost))
	}
	cacheAdmin := opts.CacheAdmin
	if cacheAdmin == nil && opts.Governance != nil {
		cacheAdmin = opts.Governance
	}
	if cacheAdmin != nil || opts.AuditAdmin != nil {
		adminAuth := opts.AdminAuth
		if adminAuth == nil {
			adminAuth = middleware.NewAdminAuthenticator(nil)
		}
		guard := adminAuth.Middleware
		if cacheAdmin != nil {
			mux.Handle("POST /admin/cache/invalidate", guard(handlers.CacheInvalidate(cacheAdmin)))
			mux.Handle("/admin/cache/invalidate", guard(methodNotAllowed(http.MethodPost)))
			mux.Handle("GET /admin/cache/stats", guard(handlers.CacheStats(cacheAdmin)))
			mux.Handle("/admin/cache/stats", guard(methodNotAllowed(http.MethodGet)))
		}
		if opts.AuditAdmin != nil {
			mux.Handle("GET /admin/audit/status", guard(handlers.AuditStatus(opts.AuditAdmin)))
			mux.Handle("/admin/audit/status", guard(methodNotAllowed(http.MethodGet)))
		}
	}
	mux.HandleFunc("/", notFound)

	var handler http.Handler = mux
	handler = middleware.BodyLimit(opts.MaxBodyBytes)(handler)
	handler = middleware.Recovery(logger)(handler)
	handler = middleware.AccessLog(logger)(handler)
	handler = middleware.Telemetry(opts.Tracer, opts.Telemetry)(handler)
	handler = middleware.RequestID(handler)
	return handler
}

func methodNotAllowed(allow string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Allow", allow)
		apierror.MethodNotAllowed(w)
	}
}

func notFound(w http.ResponseWriter, _ *http.Request) {
	apierror.NotFound(w)
}
