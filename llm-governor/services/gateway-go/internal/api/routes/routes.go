// Package routes wires gateway HTTP handlers and middleware.
package routes

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"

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
	Workflows     *handlers.WorkflowHandlers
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
	if opts.Workflows != nil {
		wf := opts.Workflows
		if opts.Governance != nil {
			wf.AttachGovernance(opts.Governance)
			if emitter, ok := opts.Governance.DecisionSink().(interface{ EmitEvent(events.Event) error }); ok {
				wf.SetAuditEmitter(emitter)
			}
		}
		if snapshotter, ok := opts.AuditAdmin.(interface {
			SnapshotConfig(context.Context, string, []byte) (string, error)
		}); ok {
			wf.SetSnapshotStore(snapshotter)
		}
		mux.HandleFunc("POST /api/v1/workflows", wf.Create)
		mux.HandleFunc("GET /api/v1/workflows", wf.List)
		mux.HandleFunc("POST /api/v1/workflows/compare", wf.Compare)
		mux.HandleFunc("GET /api/v1/workflows/{id}", wf.Get)
		mux.HandleFunc("GET /api/v1/workflows/{id}/executions", wf.ListExecutions)
		mux.HandleFunc("GET /api/v1/workflows/{id}/graph", wf.Graph)
		mux.HandleFunc("POST /api/v1/workflows/{id}/events", wf.IngestEvents)
		mux.HandleFunc("POST /api/v1/workflows/{id}/analyze", wf.Analyze)
		mux.HandleFunc("POST /api/v1/workflows/{id}/evaluate", wf.Evaluate)
		mux.HandleFunc("GET /api/v1/workflows/{id}/evaluation", wf.GetWorkflowEvaluation)
		mux.HandleFunc("POST /api/v1/workflows/{id}/evaluation", wf.RecordEvaluation)
		mux.HandleFunc("GET /api/v1/recommendations/{id}/evaluation", wf.GetRecommendationEvaluation)
		mux.HandleFunc("GET /api/v1/workflows/{id}/recommendations", wf.ListRecommendations)
		mux.HandleFunc("GET /api/v1/workflows/{id}/directives", wf.ListDirectives)
		mux.HandleFunc("POST /api/v1/workflows/{id}/rollback", wf.RollbackWorkflow)
		mux.HandleFunc("GET /api/v1/recommendations/{id}", wf.GetRecommendation)
		mux.HandleFunc("POST /api/v1/recommendations/{id}/approve", wf.ApproveRecommendation)
		mux.HandleFunc("POST /api/v1/recommendations/{id}/reject", wf.RejectRecommendation)
		mux.HandleFunc("POST /api/v1/recommendations/{id}/rollback", wf.RollbackRecommendation)
		mux.HandleFunc("POST /workflows/{id}/analyze", wf.Analyze)
		mux.HandleFunc("GET /workflows/{id}/evaluation", wf.GetWorkflowEvaluation)
		mux.HandleFunc("POST /workflows/{id}/evaluation", wf.RecordEvaluation)
		mux.HandleFunc("GET /recommendations/{id}/evaluation", wf.GetRecommendationEvaluation)
		mux.HandleFunc("GET /workflows/{id}/recommendations", wf.ListRecommendations)
		mux.HandleFunc("GET /workflows/{id}/directives", wf.ListDirectives)
		mux.HandleFunc("POST /workflows/{id}/rollback", wf.RollbackWorkflow)
		mux.HandleFunc("GET /recommendations/{id}", wf.GetRecommendation)
		mux.HandleFunc("POST /recommendations/{id}/approve", wf.ApproveRecommendation)
		mux.HandleFunc("POST /recommendations/{id}/reject", wf.RejectRecommendation)
		mux.HandleFunc("POST /recommendations/{id}/rollback", wf.RollbackRecommendation)
		mux.HandleFunc("/api/v1/workflows", allowMethods(http.MethodGet, http.MethodPost))
	}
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

func allowMethods(methods ...string) http.HandlerFunc {
	allow := strings.Join(methods, ", ")
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions {
			w.Header().Set("Allow", allow)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Allow", allow)
		apierror.MethodNotAllowed(w)
	}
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
