// Package pipeline wires the ordered governance chain into the execution
// engine: authenticate, authorize, metadata, rate limit, estimate, route,
// reserve budget, execute, settle/release.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/tokens"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/middleware"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/invalidation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/config"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/client"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
)

// PolicyDecision is one governance stage decision emitted to a sink.
type PolicyDecision struct {
	RequestID                 string    `json:"request_id,omitempty"`
	TenantID                  string    `json:"tenant_id,omitempty"`
	KeyID                     string    `json:"key_id,omitempty"`
	Stage                     string    `json:"stage"`
	Allowed                   bool      `json:"allowed"`
	Reason                    string    `json:"reason,omitempty"`
	Provider                  string    `json:"provider,omitempty"`
	Model                     string    `json:"model,omitempty"`
	PolicyVersion             string    `json:"policy_version,omitempty"`
	PricingVersion            string    `json:"pricing_version,omitempty"`
	EstimatedPromptTokens     int       `json:"estimated_prompt_tokens,omitempty"`
	EstimatedCompletionTokens int       `json:"estimated_completion_tokens,omitempty"`
	EstimatedCostMicros       int64     `json:"estimated_cost_micros,omitempty"`
	ReservedMicros            int64     `json:"reserved_micros,omitempty"`
	ActualCostMicros          int64     `json:"actual_cost_micros,omitempty"`
	CostMicros                int64     `json:"cost_micros,omitempty"`
	SavedCostEstimateMicros   int64     `json:"saved_cost_estimate_micros,omitempty"`
	ErrorCode                 string    `json:"error_code,omitempty"`
	AdvisorUsed               bool      `json:"advisor_used,omitempty"`
	ModelVersion              string    `json:"model_version,omitempty"`
	FeatureSchemaVersion      uint32    `json:"feature_schema_version,omitempty"`
	Confidence                float64   `json:"confidence,omitempty"`
	FallbackReason            string    `json:"fallback_reason,omitempty"`
	SemanticEmbedLatencyUs    int64     `json:"semantic_embed_latency_us,omitempty"`
	SemanticSearchLatencyUs   int64     `json:"semantic_search_latency_us,omitempty"`
	SemanticTotalLatencyUs    int64     `json:"semantic_total_latency_us,omitempty"`
	CacheScope                string    `json:"cache_scope,omitempty"`
	CacheTarget               string    `json:"cache_target,omitempty"`
	CacheEpoch                string    `json:"cache_epoch,omitempty"`
	Timestamp                 time.Time `json:"timestamp"`
}

// DecisionSink receives per-stage policy decisions. Phase 7 implements a
// persistent ledger sink; the default is a no-op.
type DecisionSink interface {
	Record(PolicyDecision)
}

type noopSink struct{}

func (noopSink) Record(PolicyDecision) {}

// SinkFunc adapts a function to DecisionSink.
type SinkFunc func(PolicyDecision)

// Record implements DecisionSink.
func (f SinkFunc) Record(decision PolicyDecision) { f(decision) }

// RequestEnvelope carries HTTP request headers needed by authentication and
// metadata extraction. Prompt contents are not stored here.
type RequestEnvelope struct {
	HTTPRequest *http.Request
	Facts       metadata.RequestFacts
}

type envelopeKey struct{}

// WithRequestContext attaches request headers and facts plus a decision slot.
func WithRequestContext(ctx context.Context, r *http.Request, facts metadata.RequestFacts) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = routing.WithDecisionSlot(ctx)
	return context.WithValue(ctx, envelopeKey{}, RequestEnvelope{HTTPRequest: r, Facts: facts})
}

func envelopeFromContext(ctx context.Context) (RequestEnvelope, bool) {
	if ctx == nil {
		return RequestEnvelope{}, false
	}
	env, ok := ctx.Value(envelopeKey{}).(RequestEnvelope)
	return env, ok
}

type typedError interface {
	error
	HTTPStatus() int
	Type() string
	Code() string
}

// StageError wraps an error with the governance stage that produced it.
type StageError struct {
	Stage     string
	Err       error
	Status    int
	ErrType   string
	ErrorCode string
	Message   string
}

func (e *StageError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return e.Message
	}
	var te typedError
	if errors.As(e.Err, &te) {
		return te.Error()
	}
	return fmt.Sprintf("governance stage %s failed", e.Stage)
}

func (e *StageError) HTTPStatus() int {
	if e == nil {
		return http.StatusInternalServerError
	}
	if e.Status != 0 {
		return e.Status
	}
	var te typedError
	if errors.As(e.Err, &te) {
		if status := te.HTTPStatus(); status != 0 {
			return status
		}
	}
	return http.StatusInternalServerError
}

func (e *StageError) Type() string {
	if e == nil {
		return "server_error"
	}
	if e.ErrType != "" {
		return e.ErrType
	}
	var te typedError
	if errors.As(e.Err, &te) {
		return te.Type()
	}
	return "server_error"
}

func (e *StageError) Code() string {
	if e == nil {
		return "governance_error"
	}
	if e.ErrorCode != "" {
		return e.ErrorCode
	}
	var te typedError
	if errors.As(e.Err, &te) {
		return te.Code()
	}
	return "governance_error"
}

func (e *StageError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func stageError(stage string, err error) *StageError {
	if err == nil {
		err = errors.New("unknown governance error")
	}
	return &StageError{Stage: stage, Err: err}
}

// Options configures a Pipeline.
type Options struct {
	Tenants     authorization.TenantStore
	RateLimiter enforcement.RateLimiter
	Budgets     budgets.BudgetStore
	Estimator   tokens.Estimator
	Pricing     *pricing.Table
	Router      routing.Router
	Advisor     routing.Advisor
	Breaker     enforcement.CircuitBreaker
	Candidates  routing.Candidates
	Sink        DecisionSink
	Logger      *slog.Logger
	Cache       *exact.Runtime
	Semantic    *semantic.Runtime
	Epoch       invalidation.EpochTracker
	Metrics     metrics.Registry
}

// Pipeline implements engine.GovernanceHook and the policy dry-run evaluator.
type Pipeline struct {
	tenants      authorization.TenantStore
	rateLimiter  enforcement.RateLimiter
	budgets      budgets.BudgetStore
	estimator    tokens.Estimator
	pricing      *pricing.Table
	router       routing.Router
	breaker      enforcement.CircuitBreaker
	candidates   routing.Candidates
	sink         DecisionSink
	logger       *slog.Logger
	closers      []io.Closer
	cache        *exact.Runtime
	semantic     *semantic.Runtime
	epoch        invalidation.EpochTracker
	metrics      metrics.Registry
	cacheMetrics *metrics.CacheMetrics
}

// New validates and builds a governance pipeline.
func New(opts Options) (*Pipeline, error) {
	if opts.Tenants == nil {
		return nil, fmt.Errorf("pipeline: tenant store must not be nil")
	}
	if opts.RateLimiter == nil {
		return nil, fmt.Errorf("pipeline: rate limiter must not be nil")
	}
	if opts.Budgets == nil {
		return nil, fmt.Errorf("pipeline: budget store must not be nil")
	}
	if opts.Estimator == nil {
		opts.Estimator = tokens.NewEstimator(tokens.EstimatorConfig{})
	}
	if opts.Pricing == nil {
		return nil, fmt.Errorf("pipeline: pricing table must not be nil")
	}
	if opts.Router == nil {
		return nil, fmt.Errorf("pipeline: router must not be nil")
	}
	if opts.Sink == nil {
		opts.Sink = noopSink{}
	}
	candidates := make(routing.Candidates, len(opts.Candidates))
	copy(candidates, opts.Candidates)
	if len(candidates) == 0 {
		if dr, ok := opts.Router.(*routing.DeterministicRouter); ok {
			candidates = deriveCandidates(opts.Pricing, dr.Policy())
		}
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("pipeline: at least one routing candidate is required")
	}
	if opts.Advisor != nil {
		if dr, ok := opts.Router.(*routing.DeterministicRouter); ok {
			dr.SetAdvisor(opts.Advisor)
		}
	}
	var closers []io.Closer
	if c, ok := opts.Advisor.(io.Closer); ok {
		closers = append(closers, c)
	}
	if opts.Cache != nil {
		closers = append(closers, opts.Cache)
	}
	if opts.Semantic != nil {
		closers = append(closers, opts.Semantic)
	}
	if c, ok := opts.Budgets.(io.Closer); ok {
		closers = append(closers, c)
	}
	if c, ok := opts.RateLimiter.(io.Closer); ok {
		closers = append(closers, c)
	}
	if c, ok := opts.Epoch.(io.Closer); ok {
		closers = append(closers, c)
	}
	metricsRegistry := opts.Metrics
	if metricsRegistry == nil {
		metricsRegistry = metrics.NewMemoryRegistry()
	}
	return &Pipeline{
		tenants:      opts.Tenants,
		rateLimiter:  opts.RateLimiter,
		budgets:      opts.Budgets,
		estimator:    opts.Estimator,
		pricing:      opts.Pricing,
		router:       opts.Router,
		breaker:      opts.Breaker,
		candidates:   candidates,
		sink:         opts.Sink,
		logger:       opts.Logger,
		closers:      closers,
		cache:        opts.Cache,
		semantic:     opts.Semantic,
		epoch:        opts.Epoch,
		metrics:      metricsRegistry,
		cacheMetrics: metrics.NewCacheMetrics(metricsRegistry),
	}, nil
}

// Close releases optional advisory client and cache resources.
func (p *Pipeline) Close() error {
	if p == nil {
		return nil
	}
	var firstErr error
	for _, closer := range p.closers {
		if closer == nil {
			continue
		}
		if err := closer.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// BuildFromEnv loads tenant, pricing, and policy config files from their
// CONFIG_*_PATH environment variables and wires default in-memory stores.
func BuildFromEnv(logger *slog.Logger) (*Pipeline, error) {
	tenantStore, err := authorization.LoadFromEnv(authorization.WithLogger(logger))
	if err != nil {
		return nil, err
	}
	priceTable, err := pricing.LoadFromEnv()
	if err != nil {
		return nil, err
	}
	router, err := routing.LoadRouterFromEnv()
	if err != nil {
		return nil, err
	}
	tenants := tenantStore.Tenants()
	budgetLimits := make(map[string]budgets.Limits, len(tenants))
	rateLimits := make(map[string]enforcement.RateLimit, len(tenants))
	for _, tenant := range tenants {
		budgetLimits[tenant.ID] = budgets.Limits{
			DailyMicros:      tenant.Budget.DailyMicros,
			MonthlyMicros:    tenant.Budget.MonthlyMicros,
			PerRequestMicros: tenant.Budget.PerRequestMicros,
		}
		rateLimits[tenant.ID] = enforcement.RateLimit{
			RequestsPerSecond: tenant.RateLimit.RequestsPerSecond,
			Burst:             tenant.RateLimit.Burst,
			TokensPerMinute:   tenant.RateLimit.TokensPerMinute,
		}
	}
	enforcementCfg, err := config.LoadEnforcement()
	if err != nil {
		return nil, err
	}
	var budgetStore budgets.BudgetStore
	if enforcementCfg.BudgetStore == "redis" {
		budgetStore, err = budgets.NewRedisBudgetStore(budgetLimits, budgets.RedisBudgetOptions{
			Addr:            enforcementCfg.BudgetRedisAddr,
			KeyPrefix:       enforcementCfg.BudgetKeyPrefix,
			OpTimeout:       enforcementCfg.BudgetOpTimeout,
			PoolSize:        enforcementCfg.BudgetPoolSize,
			ReservationTTL:  enforcementCfg.BudgetReservationTTL,
			SweeperInterval: enforcementCfg.BudgetSweepInterval,
		})
	} else {
		budgetStore, err = budgets.NewMemoryStore(budgetLimits)
	}
	if err != nil {
		return nil, err
	}
	var limiter enforcement.RateLimiter
	if enforcementCfg.RateLimitStore == "redis" {
		limiter, err = enforcement.NewRedisRateLimiter(rateLimits, enforcement.RedisRateLimiterOptions{
			Addr:      enforcementCfg.RateLimitRedisAddr,
			KeyPrefix: enforcementCfg.RateLimitKeyPrefix,
			OpTimeout: enforcementCfg.RateLimitOpTimeout,
			PoolSize:  enforcementCfg.RateLimitPoolSize,
		})
	} else {
		limiter, err = enforcement.NewMemoryRateLimiter(rateLimits)
	}
	if err != nil {
		if closer, ok := budgetStore.(io.Closer); ok {
			_ = closer.Close()
		}
		return nil, err
	}
	breaker, err := enforcement.NewMemoryBreaker(enforcement.BreakerConfig{})
	if err != nil {
		return nil, err
	}
	advisorClient, err := client.NewFromEnv()
	if err != nil {
		return nil, err
	}
	var advisor routing.Advisor
	if advisorClient != nil {
		advisor = advisorClient
	}
	cacheCfg, err := config.LoadCache()
	if err != nil {
		return nil, err
	}
	var cacheRuntime *exact.Runtime
	if cacheCfg.Enabled {
		store := exact.NewRedisStore(exact.RedisOptions{
			Addr:      cacheCfg.RedisAddr,
			Prefix:    cacheCfg.KeyPrefix,
			OpTimeout: cacheCfg.OpTimeout,
			PoolSize:  cacheCfg.PoolSize,
		})
		cacheRuntime, err = exact.NewRuntime(store, exact.RuntimeOptions{
			MaxEntryBytes: cacheCfg.MaxEntryBytes,
			DefaultTTL:    cacheCfg.TTL,
			Workers:       cacheCfg.PopulateWorkers,
			QueueCapacity: cacheCfg.PopulateQueueCapacity,
			Logger:        logger,
		})
		if err != nil {
			return nil, err
		}
	}
	semanticCfg, err := config.LoadSemantic()
	if err != nil {
		if cacheRuntime != nil {
			_ = cacheRuntime.Close()
		}
		return nil, err
	}
	var (
		semanticRuntime *semantic.Runtime
		semanticStore   *semantic.PostgresStore
	)
	if semanticCfg.Enabled {
		store, storeErr := semantic.NewPostgresStore(semantic.PostgresOptions{
			DSN:         semanticCfg.PostgresDSN,
			PoolSize:    semanticCfg.PoolSize,
			OpTimeout:   semanticCfg.SearchTimeout,
			DialTimeout: semanticCfg.SearchTimeout,
		})
		if storeErr != nil {
			if logger != nil {
				logger.Warn("semantic cache disabled: postgres store init failed", "err", storeErr)
			}
		} else {
			semanticStore = store
			var embedder semantic.Embedder
			if advisorClient != nil && advisorClient.Enabled() {
				embedder = semantic.ClientEmbedder{Client: advisorClient, Timeout: semanticCfg.EmbedTimeout}
			}
			semanticRuntime, err = semantic.NewRuntime(semantic.Options{
				Store:         store,
				Embedder:      embedder,
				Threshold:     semanticCfg.Threshold,
				EmbedTimeout:  semanticCfg.EmbedTimeout,
				SearchTimeout: semanticCfg.SearchTimeout,
				DefaultTTL:    cacheCfg.TTL,
				MaxEntryBytes: cacheCfg.MaxEntryBytes,
				Workers:       semanticCfg.PopulateWorkers,
				QueueCapacity: semanticCfg.PopulateQueueCapacity,
				Logger:        logger,
			})
			if err != nil {
				store.Close()
				if cacheRuntime != nil {
					_ = cacheRuntime.Close()
				}
				return nil, err
			}
		}
	}
	var epochTracker invalidation.ScopedEpochTracker
	if cacheCfg.Enabled {
		epochTracker = invalidation.NewRedisEpoch(invalidation.RedisEpochOptions{
			Addr:      cacheCfg.RedisAddr,
			Prefix:    cacheCfg.EpochPrefix,
			OpTimeout: cacheCfg.OpTimeout,
			PoolSize:  cacheCfg.PoolSize,
		})
	} else {
		epochTracker = invalidation.NewMemoryEpoch(cacheCfg.Epoch)
	}
	pipe, err := New(Options{
		Tenants:     tenantStore,
		RateLimiter: limiter,
		Budgets:     budgetStore,
		Estimator:   tokens.NewEstimator(tokens.EstimatorConfig{}),
		Pricing:     priceTable,
		Router:      router,
		Advisor:     advisor,
		Breaker:     breaker,
		Sink:        noopSink{},
		Logger:      logger,
		Cache:       cacheRuntime,
		Semantic:    semanticRuntime,
		Epoch:       epochTracker,
	})
	if err != nil {
		return nil, err
	}
	policyVersion := router.PolicyVersion()
	for _, tenant := range tenants {
		models := append([]string(nil), tenant.AllowedModels...)
		for _, model := range models {
			if model == "*" {
				models = append(models, priceTable.Models()...)
				break
			}
		}
		if bumped, recErr := pipe.ReconcileCacheConfig(context.Background(), tenant.ID, models, policyVersion); recErr != nil {
			if logger != nil {
				logger.Warn("cache epoch reconcile skipped", "tenant", tenant.ID, "err", recErr)
			}
		} else if len(bumped) > 0 && logger != nil {
			logger.Info("cache epochs bumped on config load", "tenant", tenant.ID, "changes", len(bumped))
		}
	}
	if semanticStore != nil && semanticRuntime != nil {
		gc := semantic.NewGC(semantic.GCOptions{
			Store:     semanticStore,
			BatchSize: cacheCfg.GCBatchSize,
			Interval:  cacheCfg.GCInterval,
			Logger:    logger,
			Tenants: func() map[string]string {
				epochs := make(map[string]string, len(tenants))
				for _, tenant := range tenants {
					epochs[tenant.ID] = epochTracker.Epoch(tenant.ID)
				}
				return epochs
			},
		})
		if gc != nil {
			gcCtx, gcCancel := context.WithCancel(context.Background())
			gc.Start(gcCtx)
			pipe.closers = append(pipe.closers, closerFunc(func() error {
				gcCancel()
				gc.Close()
				return nil
			}))
		}
	}
	return pipe, nil
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }

func deriveCandidates(table *pricing.Table, policy *routing.Policy) routing.Candidates {
	if table == nil {
		return nil
	}
	models := table.Models()
	out := make(routing.Candidates, 0, len(models))
	for _, model := range models {
		price, ok := table.Price(model)
		if !ok {
			continue
		}
		contextWindow := 0
		if policy != nil {
			contextWindow = policy.ContextWindow(model)
		}
		out = append(out, routing.Candidate{
			Provider:                     price.Provider,
			Model:                        model,
			ContextWindow:                contextWindow,
			InputMicrosPerMillionTokens:  price.InputMicrosPerMillionTokens,
			OutputMicrosPerMillionTokens: price.OutputMicrosPerMillionTokens,
		})
	}
	return out
}

// CacheStats returns per-tenant cache counters and saved cost estimate.
func (p *Pipeline) CacheStats(tenantID string) metrics.CacheStats {
	if p == nil {
		return metrics.CacheStats{Tenant: tenantID, SkipReasons: map[string]int64{}}
	}
	return p.cacheMetrics.Stats(tenantID)
}

// InvalidateCache bumps the tenant cache epoch for the requested scope and
// emits an audit event. Cache invalidation is an admin operation.
func (p *Pipeline) InvalidateCache(ctx context.Context, tenantID string, scope invalidation.Scope, target string) (string, error) {
	if p == nil || p.epoch == nil {
		return "", errors.New("pipeline: cache epoch tracker unavailable")
	}
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return "", invalidation.ErrTenantRequired
	}
	scope = invalidation.Scope(strings.ToLower(strings.TrimSpace(string(scope))))
	target = strings.TrimSpace(target)
	var (
		epoch string
		err   error
	)
	if scoped, ok := p.epoch.(invalidation.ScopedEpochTracker); ok {
		epoch, err = scoped.InvalidateScope(ctx, tenantID, scope, target)
	} else {
		if scope != invalidation.ScopeAll {
			err = fmt.Errorf("cache invalidation: scope %q requires a scoped epoch tracker", scope)
		} else if bumped, ok := p.epoch.(interface{ Invalidate(string) string }); ok {
			epoch = bumped.Invalidate(tenantID)
		} else {
			err = errors.New("cache invalidation: epoch tracker is not invalidatable")
		}
	}
	if err != nil {
		p.emit(PolicyDecision{
			Stage: "admin_cache_invalidate", Allowed: false, TenantID: tenantID,
			Reason: "invalidate_failed", CacheScope: string(scope), CacheTarget: target,
			ErrorCode: "cache_invalidation_failed",
		})
		return "", err
	}
	p.emit(PolicyDecision{
		Stage: "admin_cache_invalidate", Allowed: true, TenantID: tenantID,
		Reason: "invalidated", CacheScope: string(scope), CacheTarget: target, CacheEpoch: epoch,
	})
	return epoch, nil
}

// ReconcileCacheConfig records allowed models and policy version and bumps
// scoped epochs when a model is deprecated or the policy version changes.
func (p *Pipeline) ReconcileCacheConfig(ctx context.Context, tenantID string, models []string, policyVersion string) ([]string, error) {
	if p == nil || p.epoch == nil {
		return nil, nil
	}
	scoped, ok := p.epoch.(invalidation.ScopedEpochTracker)
	if !ok {
		return nil, nil
	}
	bumped, err := scoped.ReconcileConfig(ctx, tenantID, models, policyVersion)
	if err != nil {
		return nil, err
	}
	for _, change := range bumped {
		decision := PolicyDecision{
			Stage: "cache_epoch_auto_bump", Allowed: true, TenantID: tenantID,
			Reason: "config_change", CacheTarget: change,
		}
		if change == "policy_version" {
			decision.CacheScope = string(invalidation.ScopePolicyVersion)
			decision.PolicyVersion = policyVersion
		} else if strings.HasPrefix(change, "model:") {
			decision.CacheScope = string(invalidation.ScopeModel)
			decision.CacheTarget = strings.TrimPrefix(change, "model:")
		}
		p.emit(decision)
	}
	return bumped, nil
}

func (p *Pipeline) emit(decision PolicyDecision) {
	if p == nil || p.sink == nil {
		return
	}
	if decision.Timestamp.IsZero() {
		decision.Timestamp = time.Now().UTC()
	}
	p.sink.Record(decision)
}

type prepared struct {
	meta          metadata.RequestMeta
	identity      authorization.Identity
	decision      routing.Decision
	routedEst     tokens.Estimate
	cost          int64
	reservationID budgets.ReservationID

	cacheHit          bool
	cachedEntry       *exact.Entry
	cacheKey          string
	cacheWrite        bool
	cacheTTL          time.Duration
	savedCostEstimate int64
	semanticPopulate  *semantic.PopulateInput
}

func (p *Pipeline) prepare(ctx context.Context, req *interfaces.Request, dryRun bool) (*prepared, error) {
	if req == nil {
		req = &interfaces.Request{}
	}
	env, ok := envelopeFromContext(ctx)
	if !ok || env.HTTPRequest == nil {
		err := &StageError{
			Stage: "authenticate", Status: http.StatusUnauthorized,
			ErrType: "invalid_request_error", ErrorCode: "invalid_api_key",
			Message: "invalid api key", Err: authorization.ErrInvalidAPIKey,
		}
		p.emit(PolicyDecision{Stage: "authenticate", Allowed: false, ErrorCode: err.Code(), Reason: err.Message})
		return nil, err
	}
	facts := env.Facts
	if facts.Model == "" {
		facts.Model = req.Model
	}
	if facts.MessageCount == 0 {
		facts.MessageCount = len(req.Messages)
	}
	if facts.MaxTokens == nil {
		facts.MaxTokens = req.Params.MaxTokens
	}
	facts.Stream = facts.Stream || req.Stream

	// Stage: authenticate.
	apiKey, err := authorization.ParseBearer(env.HTTPRequest.Header.Get("Authorization"))
	if err != nil {
		wrapped := stageError("authenticate", err)
		p.emit(PolicyDecision{Stage: "authenticate", Allowed: false, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		return nil, wrapped
	}
	identity, err := p.tenants.Authenticate(ctx, apiKey)
	if err != nil {
		wrapped := stageError("authenticate", err)
		p.emit(PolicyDecision{Stage: "authenticate", Allowed: false, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		return nil, wrapped
	}
	p.emit(PolicyDecision{Stage: "authenticate", Allowed: true, TenantID: identity.TenantID, KeyID: identity.KeyID, Reason: "authenticated"})

	// Stage: authorize model.
	requestedModel := req.Model
	if requestedModel == "" {
		requestedModel = facts.Model
	}
	if err := authorization.AuthorizeModel(identity, requestedModel); err != nil {
		wrapped := stageError("authorize_model", err)
		p.emit(PolicyDecision{Stage: "authorize_model", Allowed: false, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		return nil, wrapped
	}
	p.emit(PolicyDecision{Stage: "authorize_model", Allowed: true, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, Reason: "allowed"})

	// Stage: extract metadata.
	meta, err := metadata.Extract(env.HTTPRequest, facts)
	if err != nil {
		wrapped := &StageError{
			Stage: "extract_meta", Err: err, Status: http.StatusBadRequest,
			ErrType: "invalid_request_error", ErrorCode: "invalid_metadata", Message: err.Error(),
		}
		p.emit(PolicyDecision{Stage: "extract_meta", Allowed: false, TenantID: identity.TenantID, KeyID: identity.KeyID, ErrorCode: wrapped.Code(), Reason: wrapped.Message})
		return nil, wrapped
	}
	meta = meta.WithIdentity(identity.TenantID, identity.KeyID)
	if meta.RequestID == "" {
		if id := middleware.RequestIDFromContext(ctx); id != "" {
			meta.RequestID = id
		}
	}
	meta.AllowedModels = append([]string(nil), identity.Tenant.AllowedModels...)
	p.emit(PolicyDecision{Stage: "extract_meta", Allowed: true, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, Reason: "extracted"})

	// Estimate is computed for the requested model before rate limiting so the
	// token-per-minute limiter can charge the conservative upper bound.
	est := p.estimator.Estimate(requestedModel, req.Messages, req.Params.MaxTokens)
	meta.EstimatedPromptTokens = est.PromptTokens
	meta.EstimatedCompletionTokens = est.CompletionTokens

	// Stage: rate limit.
	if !dryRun {
		decision, err := p.rateLimiter.Allow(ctx, identity.TenantID, identity.KeyID, est.TotalTokens())
		if err != nil {
			wrapped := stageError("rate_limit", err)
			p.emit(PolicyDecision{Stage: "rate_limit", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
			return nil, wrapped
		}
		if !decision.Allowed {
			wrapped := stageError("rate_limit", decision.Err())
			p.emit(PolicyDecision{
				Stage: "rate_limit", Allowed: false, RequestID: meta.RequestID,
				TenantID: identity.TenantID, KeyID: identity.KeyID,
				ErrorCode: wrapped.Code(), Reason: decision.Limit,
			})
			return nil, wrapped
		}
		p.emit(PolicyDecision{Stage: "rate_limit", Allowed: true, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Reason: "allowed"})
	}

	// Stage: estimate.
	p.emit(PolicyDecision{
		Stage: "estimate", Allowed: true, RequestID: meta.RequestID,
		TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel,
		EstimatedPromptTokens: est.PromptTokens, EstimatedCompletionTokens: est.CompletionTokens,
		Reason: "upper_bound",
	})

	// Stage: route.
	var decision routing.Decision
	excluded := make(map[string]bool)
	for {
		candidates := p.candidateSet(excluded)
		if p.isMLAssisted() {
			p.markBudgetFeasibility(meta, identity, req, candidates)
		}
		decision, err = p.router.Route(ctx, meta, candidates)
		if err != nil {
			wrapped := stageError("route", err)
			p.emit(PolicyDecision{Stage: "route", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
			return nil, wrapped
		}
		if dryRun || p.breaker == nil {
			break
		}
		if p.breaker.Allow(decision.Provider, decision.Model) {
			break
		}
		excluded[breakerCandidateKey(decision.Provider, decision.Model)] = true
		if len(excluded) >= len(p.candidates) {
			noRoute := &routing.NoRouteError{Reason: "all_breakers_open"}
			wrapped := stageError("route", noRoute)
			p.emit(PolicyDecision{Stage: "route", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
			return nil, wrapped
		}
	}
	routing.SetDecision(ctx, decision)
	p.emit(PolicyDecision{
		Stage: "route", Allowed: true, RequestID: meta.RequestID,
		TenantID: identity.TenantID, KeyID: identity.KeyID,
		Provider: decision.Provider, Model: decision.Model,
		PolicyVersion: decision.PolicyVersion, Reason: decision.Reason,
		AdvisorUsed: decision.AdvisorUsed, ModelVersion: decision.ModelVersion,
		FeatureSchemaVersion: decision.FeatureSchemaVersion,
		Confidence:           decision.Confidence, FallbackReason: decision.FallbackReason,
	})

	routedEst := tokens.Estimate{
		PromptTokens:     est.PromptTokens,
		CompletionTokens: p.estimator.Estimate(decision.Model, nil, req.Params.MaxTokens).CompletionTokens,
	}
	cost, err := p.pricing.CostTokens(decision.Model, routedEst.PromptTokens, routedEst.CompletionTokens)
	if err != nil {
		if !dryRun && p.breaker != nil {
			p.breaker.Record(decision.Provider, decision.Model, enforcement.BreakerOutcome{Err: context.Canceled})
		}
		wrapped := stageError("reserve_budget", err)
		p.emit(PolicyDecision{Stage: "reserve_budget", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Provider: decision.Provider, Model: decision.Model, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		return nil, wrapped
	}

	var (
		cacheHit          bool
		cachedEntry       *exact.Entry
		cacheKey          string
		cacheWrite        bool
		cacheTTL          time.Duration
		savedCostEstimate int64
		semanticPopulate  *semantic.PopulateInput
	)
	if !dryRun && p.cache == nil {
		p.cacheMetrics.Skip(identity.TenantID, "cache_disabled")
	}
	if !dryRun && p.cache != nil {
		header := ""
		if env.HTTPRequest != nil {
			header = env.HTTPRequest.Header.Get(exact.CacheHeader)
		}
		cacheDecision := exact.Evaluate(req, tenantCachePolicy(identity.Tenant), header, p.cache.DefaultTTL, p.cache.MaxEntryBytes)
		if cacheDecision.Cacheable {
			epoch := ""
			epochUnavailable := false
			if p.epoch != nil {
				if scoped, ok := p.epoch.(invalidation.ScopedEpochTracker); ok {
					epoch = scoped.EpochFor(ctx, identity.TenantID, requestedModel, decision.PolicyVersion)
					if epoch != "" && decision.Model != "" && decision.Model != requestedModel {
						routedEpoch := scoped.EpochFor(ctx, identity.TenantID, decision.Model, decision.PolicyVersion)
						if routedEpoch == "" {
							epoch = ""
						} else if routedEpoch != epoch {
							epoch = epoch + "|routed:" + routedEpoch
						}
					}
					if epoch == "" {
						epochUnavailable = true
					}
				} else {
					epoch = p.epoch.Epoch(identity.TenantID)
				}
			}
			if epochUnavailable {
				p.cacheMetrics.Skip(identity.TenantID, "epoch_unavailable")
				if p.logger != nil {
					p.logger.Debug("cache skipped", "reason", "epoch_unavailable")
				}
			} else {
				cacheTTL = cacheDecision.TTL
				key, keyErr := exact.BuildKeyFromRequest(identity.TenantID, epoch, requestedModel, decision.PolicyVersion, req)
				if keyErr != nil {
					p.cacheMetrics.Skip(identity.TenantID, "key_error")
					if p.logger != nil {
						p.logger.Debug("cache key build failed", "err", keyErr)
					}
				} else {
					cacheKey = key
					cacheWrite = cacheDecision.Populate
					if cacheDecision.Lookup {
						entry, ok := p.cache.Get(ctx, key)
						if !ok {
							p.cacheMetrics.Miss(identity.TenantID, "exact", "miss")
						}
						if ok {
							served := servedModelOf(entry)
							if served != "" {
								if recheckErr := authorization.AuthorizeModel(identity, served); recheckErr != nil {
									code := "model_not_allowed"
									var apiErr *authorization.APIError
									if errors.As(recheckErr, &apiErr) && apiErr.Code() != "" {
										code = apiErr.Code()
									}
									p.cacheMetrics.Miss(identity.TenantID, "exact", "stale_model_not_allowed")
									p.emit(PolicyDecision{
										Stage: "cache_recheck", Allowed: false, RequestID: meta.RequestID,
										TenantID: identity.TenantID, KeyID: identity.KeyID,
										Model: served, ErrorCode: code, Reason: "stale_model_not_allowed",
									})
								} else {
									cacheHit = true
									cachedEntry = entry
									savedCostEstimate = p.savedCostEstimate(served, entry.Usage, cost)
									p.cacheMetrics.Hit(identity.TenantID, "exact")
									p.cacheMetrics.SavedCost(identity.TenantID, savedCostEstimate)
									p.emit(PolicyDecision{
										Stage: "cache_hit", Allowed: true, RequestID: meta.RequestID,
										TenantID: identity.TenantID, KeyID: identity.KeyID,
										Provider: decision.Provider, Model: served,
										PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
										CostMicros: 0, ActualCostMicros: 0,
										SavedCostEstimateMicros: savedCostEstimate, Reason: "exact_hit",
									})
								}
							} else {
								p.cacheMetrics.Miss(identity.TenantID, "exact", "missing_model")
							}
						}
					}
					if !cacheHit && p.semantic != nil && identity.Tenant.Cache.SemanticEnabled {
						reqInput, eligible, inputErr := semantic.BuildRequestInput(identity.TenantID, epoch, requestedModel, req)
						if inputErr != nil {
							if p.logger != nil {
								p.logger.Debug("semantic cache partition build failed", "err", inputErr)
							}
						} else if eligible {
							partitionHash := reqInput.Partition.Hash()
							lookupInput := semantic.LookupInput{
								TenantID:       identity.TenantID,
								CacheEpoch:     epoch,
								RequestedModel: requestedModel,
								PartitionHash:  partitionHash,
								FinalUserText:  reqInput.FinalUserText,
								Threshold:      identity.Tenant.Cache.SemanticThreshold,
								TTL:            cacheTTL,
							}
							var (
								vector           []float32
								embeddingModel   string
								embeddingVersion string
							)
							if cacheDecision.Lookup {
								result := p.semantic.Lookup(ctx, lookupInput)
								embedUs := durationMicros(result.EmbedLatency)
								searchUs := durationMicros(result.SearchLatency)
								totalUs := durationMicros(result.TotalLatency)
								if len(result.Vector) == semantic.EmbeddingDim {
									vector = result.Vector
									embeddingModel = result.EmbeddingModelName
									embeddingVersion = result.EmbeddingModelVersion
								}
								if result.Hit && result.Entry != nil {
									served := servedModelOf(result.Entry)
									if served != "" {
										if recheckErr := authorization.AuthorizeModel(identity, served); recheckErr != nil {
											code := "model_not_allowed"
											var apiErr *authorization.APIError
											if errors.As(recheckErr, &apiErr) && apiErr.Code() != "" {
												code = apiErr.Code()
											}
											p.cacheMetrics.Miss(identity.TenantID, "semantic", "stale_model_not_allowed")
											p.emit(PolicyDecision{
												Stage: "cache_recheck", Allowed: false, RequestID: meta.RequestID,
												TenantID: identity.TenantID, KeyID: identity.KeyID,
												Model: served, ErrorCode: code, Reason: "stale_model_not_allowed",
											})
										} else {
											cacheHit = true
											cachedEntry = result.Entry
											savedCostEstimate = p.savedCostEstimate(served, result.Entry.Usage, cost)
											p.cacheMetrics.Hit(identity.TenantID, "semantic")
											p.cacheMetrics.SavedCost(identity.TenantID, savedCostEstimate)
											p.emit(PolicyDecision{
												Stage: "cache_hit", Allowed: true, RequestID: meta.RequestID,
												TenantID: identity.TenantID, KeyID: identity.KeyID,
												Provider: decision.Provider, Model: served,
												PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
												CostMicros: 0, ActualCostMicros: 0,
												SavedCostEstimateMicros: savedCostEstimate, Reason: "semantic_hit",
												SemanticEmbedLatencyUs: embedUs, SemanticSearchLatencyUs: searchUs, SemanticTotalLatencyUs: totalUs,
											})
										}
									} else {
										p.cacheMetrics.Miss(identity.TenantID, "semantic", "missing_model")
									}
								}
								if !cacheHit {
									reason := result.Reason
									if result.Hit {
										reason = "stale_model_not_allowed"
									}
									p.cacheMetrics.Miss(identity.TenantID, "semantic", reason)
									p.emit(PolicyDecision{
										Stage: "semantic_lookup", Allowed: false, RequestID: meta.RequestID,
										TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel,
										Reason:                 reason,
										SemanticEmbedLatencyUs: embedUs, SemanticSearchLatencyUs: searchUs, SemanticTotalLatencyUs: totalUs,
									})
								}
							} else if cacheDecision.Populate {
								embedding, embedLatency, reason := p.semantic.EmbedText(ctx, reqInput.FinalUserText)
								embedUs := durationMicros(embedLatency)
								if reason != "" {
									p.emit(PolicyDecision{
										Stage: "semantic_lookup", Allowed: false, RequestID: meta.RequestID,
										TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel,
										Reason: reason, SemanticEmbedLatencyUs: embedUs, SemanticTotalLatencyUs: embedUs,
									})
								} else {
									vector = embedding.Values
									embeddingModel = embedding.ModelName
									embeddingVersion = embedding.ModelVersion
								}
							}
							if !cacheHit && cacheDecision.Populate && len(vector) == semantic.EmbeddingDim &&
								embeddingModel != "" && embeddingVersion != "" {
								semanticPopulate = &semantic.PopulateInput{
									TenantID:              identity.TenantID,
									CacheEpoch:            epoch,
									PartitionHash:         partitionHash,
									Embedding:             append([]float32(nil), vector...),
									EmbeddingModelName:    embeddingModel,
									EmbeddingModelVersion: embeddingVersion,
									TTL:                   cacheTTL,
								}
							}
						}
					}
				}
			}
		} else if cacheDecision.Bypass {
			p.cacheMetrics.Bypass(identity.TenantID, cacheDecision.Reason)
			if p.logger != nil {
				p.logger.Debug("cache skipped", "reason", cacheDecision.Reason)
			}
		} else {
			p.cacheMetrics.Skip(identity.TenantID, cacheDecision.Reason)
			if p.logger != nil {
				p.logger.Debug("cache skipped", "reason", cacheDecision.Reason)
			}
		}
	}
	if cacheHit {
		return &prepared{
			meta: meta, identity: identity, decision: decision,
			routedEst: routedEst, cost: 0,
			cacheHit: cacheHit, cachedEntry: cachedEntry,
			cacheKey: cacheKey, cacheWrite: false, cacheTTL: cacheTTL,
			savedCostEstimate: savedCostEstimate,
		}, nil
	}

	if dryRun {
		p.emit(PolicyDecision{
			Stage: "reserve_budget", Allowed: true, RequestID: meta.RequestID,
			TenantID: identity.TenantID, KeyID: identity.KeyID,
			Provider: decision.Provider, Model: decision.Model,
			PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
			EstimatedPromptTokens: routedEst.PromptTokens, EstimatedCompletionTokens: routedEst.CompletionTokens,
			EstimatedCostMicros: cost, Reason: "dry_run",
		})
		return &prepared{meta: meta, identity: identity, decision: decision, routedEst: routedEst, cost: cost}, nil
	}

	if meta.HasMaxCost && cost > meta.MaxCostMicros {
		exceeded := &budgets.ExceededError{
			Tenant: identity.TenantID, Scope: "max_cost", Limit: meta.MaxCostMicros,
			Requested: cost,
		}
		if p.breaker != nil {
			p.breaker.Record(decision.Provider, decision.Model, enforcement.BreakerOutcome{Err: context.Canceled})
		}
		wrapped := stageError("reserve_budget", exceeded)
		p.emit(PolicyDecision{Stage: "reserve_budget", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Provider: decision.Provider, Model: decision.Model, EstimatedCostMicros: cost, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		return nil, wrapped
	}

	// Stage: reserve budget.
	reservationID, err := p.budgets.Reserve(identity.TenantID, cost)
	if err != nil {
		if p.breaker != nil {
			p.breaker.Record(decision.Provider, decision.Model, enforcement.BreakerOutcome{Err: context.Canceled})
		}
		wrapped := stageError("reserve_budget", err)
		p.emit(PolicyDecision{Stage: "reserve_budget", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Provider: decision.Provider, Model: decision.Model, EstimatedCostMicros: cost, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		return nil, wrapped
	}
	p.emit(PolicyDecision{
		Stage: "reserve_budget", Allowed: true, RequestID: meta.RequestID,
		TenantID: identity.TenantID, KeyID: identity.KeyID,
		Provider: decision.Provider, Model: decision.Model,
		PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
		EstimatedPromptTokens: routedEst.PromptTokens, EstimatedCompletionTokens: routedEst.CompletionTokens,
		EstimatedCostMicros: cost, ReservedMicros: cost, Reason: "reserved",
	})
	return &prepared{
		meta: meta, identity: identity, decision: decision,
		routedEst: routedEst, cost: cost, reservationID: reservationID,
		cacheKey: cacheKey, cacheWrite: cacheWrite, cacheTTL: cacheTTL,
		semanticPopulate: semanticPopulate,
	}, nil
}

func (p *Pipeline) isMLAssisted() bool {
	if p == nil || p.router == nil {
		return false
	}
	if sr, ok := p.router.(interface{ Strategy() string }); ok {
		return sr.Strategy() == routing.StrategyMLAssisted
	}
	return false
}

func (p *Pipeline) markBudgetFeasibility(meta metadata.RequestMeta, identity authorization.Identity, req *interfaces.Request, candidates routing.Candidates) {
	if p == nil || len(candidates) == 0 {
		return
	}
	var maxTokens *int
	if req != nil {
		maxTokens = req.Params.MaxTokens
	}
	var snap budgets.Snapshot
	var haveSnap bool
	if snapshots, ok := p.budgets.(interface {
		Snapshot(string) (budgets.Snapshot, error)
	}); ok {
		if value, err := snapshots.Snapshot(identity.TenantID); err == nil {
			snap = value
			haveSnap = true
		}
	}
	limits := identity.Tenant.Budget
	for i := range candidates {
		cost, err := p.candidateCost(candidates[i], meta.EstimatedPromptTokens, maxTokens)
		if err != nil {
			candidates[i].BudgetInfeasible = true
			continue
		}
		infeasible := false
		if meta.HasMaxCost && cost > meta.MaxCostMicros {
			infeasible = true
		}
		if limits.PerRequestMicros > 0 && cost > limits.PerRequestMicros {
			infeasible = true
		}
		if haveSnap {
			if limits.DailyMicros > 0 && cost > limits.DailyMicros-(snap.DailySpent+snap.DailyReserved) {
				infeasible = true
			}
			if limits.MonthlyMicros > 0 && cost > limits.MonthlyMicros-(snap.MonthlySpent+snap.MonthlyReserved) {
				infeasible = true
			}
		}
		candidates[i].BudgetInfeasible = infeasible
	}
}

func (p *Pipeline) candidateCost(candidate routing.Candidate, promptTokens int, maxTokens *int) (int64, error) {
	completion := p.estimator.Estimate(candidate.Model, nil, maxTokens).CompletionTokens
	return p.pricing.CostTokens(candidate.Model, promptTokens, completion)
}

func breakerCandidateKey(provider, model string) string {
	return provider + "\x00" + model
}

func (p *Pipeline) candidateSet(excluded map[string]bool) routing.Candidates {
	out := make(routing.Candidates, len(p.candidates))
	for i, candidate := range p.candidates {
		if excluded[breakerCandidateKey(candidate.Provider, candidate.Model)] {
			candidate.Open = true
		} else if p.breaker != nil && !p.breaker.Available(candidate.Provider, candidate.Model) {
			candidate.Open = true
		}
		out[i] = candidate
	}
	return out
}

// PreExecute implements engine.PreExecuteHook. Engine.New detects the richer
// GovernanceHook on this value and uses governed execution with settlement and
// pre-commit fallback retry.
func (p *Pipeline) PreExecute(ctx context.Context, req *interfaces.Request) (engine.ReleaseFunc, error) {
	attempt, err := p.Begin(ctx, req)
	if err != nil {
		return nil, err
	}
	return attempt.Release, nil
}

// Begin implements engine.GovernanceHook.
func (p *Pipeline) Begin(ctx context.Context, req *interfaces.Request) (engine.Attempt, error) {
	prep, err := p.prepare(ctx, req, false)
	if err != nil {
		return nil, err
	}
	reqForAttempt := req
	if reqForAttempt == nil {
		reqForAttempt = &interfaces.Request{}
	}
	model := prep.decision.Model
	if prep.cacheHit && prep.cachedEntry != nil {
		if served := servedModelOf(prep.cachedEntry); served != "" {
			model = served
		}
	}
	a := &attempt{
		p:                 p,
		meta:              prep.meta,
		identity:          prep.identity,
		requestedModel:    reqForAttempt.Model,
		decision:          prep.decision,
		provider:          prep.decision.Provider,
		model:             model,
		reservationID:     prep.reservationID,
		reservedAmount:    prep.cost,
		promptTokens:      prep.routedEst.PromptTokens,
		fallbacks:         append([]routing.Fallback(nil), prep.decision.Fallbacks...),
		cacheHit:          prep.cacheHit,
		cachedEntry:       prep.cachedEntry,
		cacheKey:          prep.cacheKey,
		cacheWrite:        prep.cacheWrite,
		cacheTTL:          prep.cacheTTL,
		savedCostEstimate: prep.savedCostEstimate,
		semanticPopulate:  prep.semanticPopulate,
	}
	if reqForAttempt.Params.MaxTokens != nil {
		a.maxTokens = *reqForAttempt.Params.MaxTokens
		a.hasMaxTokens = true
	}
	return a, nil
}

// Evaluation is the dry-run policy evaluation response.
type Evaluation struct {
	Routing                   routing.Decision `json:"routing"`
	EstimatedPromptTokens     int              `json:"estimated_prompt_tokens"`
	EstimatedCompletionTokens int              `json:"estimated_completion_tokens"`
	EstimatedCostMicros       int64            `json:"estimated_cost_micros"`
	PolicyVersion             string           `json:"policy_version"`
	PricingVersion            string           `json:"pricing_version"`
	TenantID                  string           `json:"tenant_id"`
	KeyID                     string           `json:"key_id"`
}

// Evaluate runs authenticated routing and cost estimation without rate-limit
// consumption, budget reservation, or provider execution.
func (p *Pipeline) Evaluate(ctx context.Context, req *interfaces.Request) (Evaluation, error) {
	prep, err := p.prepare(ctx, req, true)
	if err != nil {
		return Evaluation{}, err
	}
	return Evaluation{
		Routing:                   prep.decision,
		EstimatedPromptTokens:     prep.routedEst.PromptTokens,
		EstimatedCompletionTokens: prep.routedEst.CompletionTokens,
		EstimatedCostMicros:       prep.cost,
		PolicyVersion:             prep.decision.PolicyVersion,
		PricingVersion:            p.pricing.Version(),
		TenantID:                  prep.identity.TenantID,
		KeyID:                     prep.identity.KeyID,
	}, nil
}

type attempt struct {
	p                 *Pipeline
	meta              metadata.RequestMeta
	identity          authorization.Identity
	requestedModel    string
	decision          routing.Decision
	provider          string
	model             string
	reservationID     budgets.ReservationID
	reservedAmount    int64
	promptTokens      int
	maxTokens         int
	hasMaxTokens      bool
	fallbackIdx       int
	fallbacks         []routing.Fallback
	retried           bool
	closed            bool
	recorded          bool
	executed          bool
	settled           bool
	settleFailed      bool
	cacheHit          bool
	cachedEntry       *exact.Entry
	cacheKey          string
	cacheWrite        bool
	cacheTTL          time.Duration
	savedCostEstimate int64
	semanticPopulate  *semantic.PopulateInput
	mu                sync.Mutex
}

func (a *attempt) maxTokensPtr() *int {
	if !a.hasMaxTokens {
		return nil
	}
	value := a.maxTokens
	return &value
}

// Model returns the routed model for this attempt.
func (a *attempt) Model() string {
	if a == nil {
		return ""
	}
	return a.model
}

// CachedResponse returns the stored response when this attempt is a cache hit.
func (a *attempt) CachedResponse() (*interfaces.Response, bool) {
	if a == nil || !a.cacheHit || a.cachedEntry == nil {
		return nil, false
	}
	return a.cachedEntry.ToResponse(), true
}

// CacheLimitBytes returns the bounded side-buffer limit for stream capture.
func (a *attempt) CacheLimitBytes() int {
	if a == nil || a.cacheHit || a.p == nil || a.p.cache == nil {
		return 0
	}
	if !a.cacheWrite && a.semanticPopulate == nil {
		return 0
	}
	return a.p.cache.MaxEntryBytes
}

// CompleteCache populates the exact and semantic caches after a complete,
// successful completion using the lookup's already-computed embedding.
func (a *attempt) CompleteCache(resp *interfaces.Response) {
	if a == nil || resp == nil || a.cacheHit || a.p == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.settled || a.settleFailed {
		return
	}
	exactPopulate := a.p.cache != nil && a.cacheWrite && a.cacheKey != ""
	semanticPopulate := a.p.semantic != nil && a.semanticPopulate != nil
	if !exactPopulate && !semanticPopulate {
		return
	}
	now := time.Now().UTC()
	if a.p.cache != nil {
		now = a.p.cache.Now()
	}
	entry := exact.NewEntry(resp, a.model, now)
	if !exact.CacheableFinish(entry.Response.FinishReason) {
		return
	}
	if a.p.cache != nil && a.p.cache.MaxEntryBytes > 0 && len(entry.Response.Content) > a.p.cache.MaxEntryBytes {
		return
	}
	if exactPopulate {
		a.p.cache.Enqueue(a.cacheKey, entry, a.cacheTTL)
	}
	if semanticPopulate {
		plan := *a.semanticPopulate
		plan.Entry = entry
		if a.cacheTTL > 0 {
			plan.TTL = a.cacheTTL
		}
		a.p.semantic.EnqueuePopulate(plan)
	}
}

func (a *attempt) emitExecute(err error, clientClosed bool) {
	if a.executed {
		return
	}
	a.executed = true
	reason := "completed"
	code := ""
	allowed := err == nil && !clientClosed
	if clientClosed {
		reason = "client_closed"
	} else if err != nil {
		reason = "failed"
		var te typedError
		if errors.As(err, &te) {
			code = te.Code()
		} else {
			code = "upstream_error"
		}
	}
	a.p.emit(PolicyDecision{
		Stage: "execute", Allowed: allowed, RequestID: a.meta.RequestID,
		TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
		Provider: a.provider, Model: a.model, PolicyVersion: a.decision.PolicyVersion,
		ErrorCode: code, Reason: reason,
	})
}

func (a *attempt) releaseWithReason(reason string) {
	if a == nil || a.closed {
		return
	}
	a.closed = true
	if a.reservationID != "" && a.p.budgets != nil {
		_ = a.p.budgets.Release(a.reservationID)
	}
	a.p.emit(PolicyDecision{
		Stage: "release", Allowed: true, RequestID: a.meta.RequestID,
		TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
		Provider: a.provider, Model: a.model, ReservedMicros: a.reservedAmount, Reason: reason,
	})
}

// Next implements engine.Attempt.
func (a *attempt) Next(ctx context.Context, err error) (engine.Attempt, bool, error) {
	if a == nil {
		return nil, false, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, false, nil
	}
	if !a.recorded {
		a.p.recordBreaker(a.provider, a.model, enforcement.BreakerOutcome{Err: err})
		a.recorded = true
	}
	a.emitExecute(err, false)

	if a.retried || !enforcement.IsCountableFailure(err) {
		return nil, false, nil
	}
	for a.fallbackIdx < len(a.fallbacks) {
		fallback := a.fallbacks[a.fallbackIdx]
		a.fallbackIdx++
		if a.p.breaker != nil && !a.p.breaker.Allow(fallback.Provider, fallback.Model) {
			continue
		}
		completion := a.p.estimator.Estimate(fallback.Model, nil, a.maxTokensPtr()).CompletionTokens
		cost, costErr := a.p.pricing.CostTokens(fallback.Model, a.promptTokens, completion)
		if costErr != nil {
			if a.p.breaker != nil {
				a.p.breaker.Record(fallback.Provider, fallback.Model, enforcement.BreakerOutcome{Err: context.Canceled})
			}
			return nil, false, stageError("retry_reserve", costErr)
		}
		a.releaseWithReason("retry_release")
		reservationID, reserveErr := a.p.budgets.Reserve(a.identity.TenantID, cost)
		if reserveErr != nil {
			if a.p.breaker != nil {
				a.p.breaker.Record(fallback.Provider, fallback.Model, enforcement.BreakerOutcome{Err: context.Canceled})
			}
			wrapped := stageError("retry_reserve", reserveErr)
			a.p.emit(PolicyDecision{
				Stage: "reserve_budget", Allowed: false, RequestID: a.meta.RequestID,
				TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
				Provider: fallback.Provider, Model: fallback.Model,
				EstimatedCostMicros: cost, ErrorCode: wrapped.Code(), Reason: "retry_reserve_failed",
			})
			return nil, false, wrapped
		}
		a.p.emit(PolicyDecision{
			Stage: "reserve_budget", Allowed: true, RequestID: a.meta.RequestID,
			TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
			Provider: fallback.Provider, Model: fallback.Model,
			PolicyVersion: a.decision.PolicyVersion, PricingVersion: a.p.pricing.Version(),
			EstimatedPromptTokens: a.promptTokens, EstimatedCompletionTokens: completion,
			EstimatedCostMicros: cost, ReservedMicros: cost, Reason: "retry_reserved",
		})
		next := &attempt{
			p: a.p, meta: a.meta, identity: a.identity,
			requestedModel: a.requestedModel, decision: a.decision,
			provider: fallback.Provider, model: fallback.Model,
			reservationID: reservationID, reservedAmount: cost,
			promptTokens: a.promptTokens, maxTokens: a.maxTokens, hasMaxTokens: a.hasMaxTokens,
			fallbackIdx: a.fallbackIdx, fallbacks: a.fallbacks,
			retried:  true,
			cacheKey: a.cacheKey, cacheWrite: a.cacheWrite,
			cacheTTL: a.cacheTTL, savedCostEstimate: a.savedCostEstimate,
			semanticPopulate: a.semanticPopulate,
		}
		return next, true, nil
	}
	return nil, false, nil
}

// Settle implements engine.Attempt.
func (a *attempt) Settle(usage interfaces.Usage, err error, clientClosed bool) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	a.closed = true
	a.settled = true
	if err != nil || clientClosed {
		a.settleFailed = true
	}
	if a.cacheHit {
		a.p.emit(PolicyDecision{
			Stage: "settle", Allowed: true, RequestID: a.meta.RequestID,
			TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
			Provider: a.provider, Model: a.model, PolicyVersion: a.decision.PolicyVersion,
			PricingVersion: a.p.pricing.Version(),
			CostMicros:     0, ActualCostMicros: 0,
			SavedCostEstimateMicros: a.savedCostEstimate, Reason: "cache_hit_settled",
		})
		return
	}
	if !a.recorded {
		a.p.recordBreaker(a.provider, a.model, enforcement.BreakerOutcome{Err: err, ClientClosed: clientClosed})
		a.recorded = true
	}
	a.emitExecute(err, clientClosed)
	actualCost := a.reservedAmount
	if usage.PromptTokens > 0 || usage.CompletionTokens > 0 {
		if cost, costErr := a.p.pricing.CostTokens(a.model, usage.PromptTokens, usage.CompletionTokens); costErr == nil {
			actualCost = cost
		}
	}
	settleOK := true
	settleCode := ""
	if a.reservationID != "" && a.p.budgets != nil {
		if settleErr := a.p.budgets.Settle(a.reservationID, actualCost); settleErr != nil {
			settleOK = false
			settleCode = "settle_failed"
			a.settleFailed = true
		}
	}
	reason := "settled"
	if clientClosed {
		reason = "settled_client_closed"
	} else if err != nil {
		reason = "settled_with_error"
	}
	a.p.emit(PolicyDecision{
		Stage: "settle", Allowed: settleOK, RequestID: a.meta.RequestID,
		TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
		Provider: a.provider, Model: a.model, PolicyVersion: a.decision.PolicyVersion,
		PricingVersion: a.p.pricing.Version(), ReservedMicros: a.reservedAmount,
		ActualCostMicros: actualCost, ErrorCode: settleCode, Reason: reason,
	})
}

// Release implements engine.Attempt.
func (a *attempt) Release() {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.releaseWithReasonLocked("released")
}

func (a *attempt) releaseWithReasonLocked(reason string) {
	if a.closed {
		return
	}
	a.closed = true
	if a.reservationID != "" && a.p.budgets != nil {
		_ = a.p.budgets.Release(a.reservationID)
	}
	a.p.emit(PolicyDecision{
		Stage: "release", Allowed: true, RequestID: a.meta.RequestID,
		TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
		Provider: a.provider, Model: a.model, ReservedMicros: a.reservedAmount, Reason: reason,
	})
}

func (p *Pipeline) recordBreaker(provider, model string, outcome enforcement.BreakerOutcome) {
	if p == nil || p.breaker == nil {
		return
	}
	p.breaker.Record(provider, model, outcome)
}

func tenantCachePolicy(tenant authorization.Tenant) exact.TenantPolicy {
	enabled := true
	if tenant.Cache.Configured {
		enabled = tenant.Cache.Enabled
	}
	return exact.TenantPolicy{
		Enabled:          enabled,
		NonDeterministic: tenant.Cache.NonDeterministic,
		AllowTools:       tenant.Cache.AllowTools,
		TTL:              time.Duration(tenant.Cache.TTLSeconds) * time.Second,
	}
}

func servedModelOf(entry *exact.Entry) string {
	if entry == nil {
		return ""
	}
	if entry.ServedModel != "" {
		return entry.ServedModel
	}
	return entry.Response.Model
}

func durationMicros(d time.Duration) int64 {
	return int64(d / time.Microsecond)
}

func (p *Pipeline) savedCostEstimate(model string, usage interfaces.Usage, fallback int64) int64 {
	if usage.PromptTokens > 0 || usage.CompletionTokens > 0 {
		if cost, err := p.pricing.CostTokens(model, usage.PromptTokens, usage.CompletionTokens); err == nil {
			return cost
		}
	}
	if fallback > 0 {
		return fallback
	}
	return 0
}
