// Package pipeline wires the ordered governance chain into the execution
// engine: authenticate, authorize, metadata, rate limit, estimate, route,
// reserve budget, execute, settle/release.
package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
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
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/traces"
	"go.opentelemetry.io/otel/trace"
)

// PolicyDecision is one governance stage decision emitted to a sink.
type PolicyDecision struct {
	RequestID                  string                `json:"request_id,omitempty"`
	TenantID                   string                `json:"tenant_id,omitempty"`
	KeyID                      string                `json:"key_id,omitempty"`
	Stage                      string                `json:"stage"`
	Allowed                    bool                  `json:"allowed"`
	Reason                     string                `json:"reason,omitempty"`
	Provider                   string                `json:"provider,omitempty"`
	Model                      string                `json:"model,omitempty"`
	PolicyVersion              string                `json:"policy_version,omitempty"`
	PricingVersion             string                `json:"pricing_version,omitempty"`
	EstimatedPromptTokens      int                   `json:"estimated_prompt_tokens,omitempty"`
	EstimatedCompletionTokens  int                   `json:"estimated_completion_tokens,omitempty"`
	EstimatedCostMicros        int64                 `json:"estimated_cost_micros,omitempty"`
	ReservedMicros             int64                 `json:"reserved_micros,omitempty"`
	ActualCostMicros           int64                 `json:"actual_cost_micros,omitempty"`
	CostMicros                 int64                 `json:"cost_micros,omitempty"`
	SavedCostEstimateMicros    int64                 `json:"saved_cost_estimate_micros,omitempty"`
	ErrorCode                  string                `json:"error_code,omitempty"`
	AdvisorUsed                bool                  `json:"advisor_used,omitempty"`
	AdvisorMode                string                `json:"advisor_mode,omitempty"`
	AdvisorRecommendedProvider string                `json:"advisor_recommended_provider,omitempty"`
	AdvisorRecommendedModel    string                `json:"advisor_recommended_model,omitempty"`
	CounterfactualCostMicros   int64                 `json:"counterfactual_cost_micros,omitempty"`
	ModelVersion               string                `json:"model_version,omitempty"`
	FeatureSchemaVersion       uint32                `json:"feature_schema_version,omitempty"`
	Confidence                 float64               `json:"confidence,omitempty"`
	FallbackReason             string                `json:"fallback_reason,omitempty"`
	SemanticEmbedLatencyUs     int64                 `json:"semantic_embed_latency_us,omitempty"`
	SemanticSearchLatencyUs    int64                 `json:"semantic_search_latency_us,omitempty"`
	SemanticTotalLatencyUs     int64                 `json:"semantic_total_latency_us,omitempty"`
	CacheScope                 string                `json:"cache_scope,omitempty"`
	CacheTarget                string                `json:"cache_target,omitempty"`
	CacheEpoch                 string                `json:"cache_epoch,omitempty"`
	CacheOutcome               string                `json:"cache_outcome,omitempty"`
	CacheSkipReason            string                `json:"cache_skip_reason,omitempty"`
	ActualPromptTokens         int                   `json:"actual_prompt_tokens,omitempty"`
	ActualCompletionTokens     int                   `json:"actual_completion_tokens,omitempty"`
	Strategy                   string                `json:"strategy,omitempty"`
	FallbackChain              []string              `json:"fallback_chain,omitempty"`
	Retries                    int                   `json:"retries,omitempty"`
	ProviderStatus             int                   `json:"provider_status,omitempty"`
	ErrorKind                  string                `json:"error_kind,omitempty"`
	LatencyTotal               time.Duration         `json:"latency_total,omitempty"`
	LatencyProvider            time.Duration         `json:"latency_provider,omitempty"`
	RoutingInputs              *RoutingInputs        `json:"routing_inputs,omitempty"`
	Timestamp                  time.Time             `json:"timestamp"`
	WorkflowID                 string                `json:"workflow_id,omitempty"`
	TaskID                     string                `json:"task_id,omitempty"`
	AgentID                    string                `json:"agent_id,omitempty"`
	ExecutionID                string                `json:"execution_id,omitempty"`
	ParentExecutionID          string                `json:"parent_execution_id,omitempty"`
	InputHash                  string                `json:"input_hash,omitempty"`
	MessageHashes              []WorkflowMessageHash `json:"message_hashes,omitempty"`
}

// WorkflowMessageHash is a per-tenant HMAC message hash and token estimate.
type WorkflowMessageHash struct {
	Hash   string `json:"hash"`
	Tokens int    `json:"tokens"`
}

type workflowContext struct {
	workflowID        string
	taskID            string
	agentID           string
	executionID       string
	parentExecutionID string
	inputHash         string
	messageHashes     []WorkflowMessageHash
}

type workflowContextKey struct{}

// RoutingInputs is the replay input snapshot attached to routing decisions.
type RoutingInputs struct {
	RequestedModel        string
	MLEligible            bool
	Candidates            []RoutingCandidateInput
	Features              FeatureSnapshot
	AdvisorRecommendation AdvisorRecommendationInput
	PolicyVersion         string
	PricingVersion        string
	FeatureSchemaVersion  uint32
	RouterConfigVersion   string
	PolicyConfigSHA256    string
	PricingConfigSHA256   string
}

// RoutingCandidateInput is one eligible candidate at decision time.
type RoutingCandidateInput struct {
	Provider      string
	Model         string
	EstCostMicros int64
	BreakerState  string
}

// FeatureSnapshot is the typed features snapshot for training/replay.
type FeatureSnapshot struct {
	FeatureSchemaVersion       uint32
	PromptTokensLowerBound     uint32
	PromptTokensUpperBound     uint32
	CompletionTokensLowerBound uint32
	CompletionTokensUpperBound uint32
	MessageCount               uint32
	LengthBucket               string
	TenantTags                 []string
}

// AdvisorRecommendationInput captures the advisor output at decision time.
type AdvisorRecommendationInput struct {
	Provider                 string
	Model                    string
	Confidence               float64
	AdvisorModelVersion      string
	AdvisorUsed              bool
	AdvisorMode              string
	CounterfactualCostMicros int64
}

// DecisionSink receives per-stage policy decisions. Phase 7 implements a
// persistent ledger sink; the default is a no-op.
type DecisionSink interface {
	Record(PolicyDecision)
}

// StrictDecisionSink reports audit enqueue failures (fail_closed mode).
type StrictDecisionSink interface {
	RecordStrict(PolicyDecision) error
}

// AuditGate checks whether audit capacity is available before provider calls.
type AuditGate interface {
	PreflightAudit() error
}

// AuditGapReporter records an audit gap marker after response commitment.
type AuditGapReporter interface {
	RecordAuditGap(requestID, tenantID string)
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

// WorkflowOptimization reports applied workflow-scoped overlays.
type WorkflowOptimization interface {
	WorkflowDedupeActive(tenantID, workflowID, agentID, taskID string) bool
}

// Options configures a Pipeline.
type Options struct {
	Tenants              authorization.TenantStore
	RateLimiter          enforcement.RateLimiter
	Budgets              budgets.BudgetStore
	Estimator            tokens.Estimator
	Pricing              *pricing.Table
	Router               routing.Router
	Advisor              routing.Advisor
	Breaker              enforcement.CircuitBreaker
	Candidates           routing.Candidates
	Sink                 DecisionSink
	Logger               *slog.Logger
	Cache                *exact.Runtime
	Semantic             *semantic.Runtime
	Epoch                invalidation.EpochTracker
	Metrics              metrics.Registry
	Tracer               *traces.Tracer
	WorkflowHasher       *metadata.Hasher
	WorkflowOptimization WorkflowOptimization
}

// Pipeline implements engine.GovernanceHook and the policy dry-run evaluator.
type Pipeline struct {
	tenants              authorization.TenantStore
	rateLimiter          enforcement.RateLimiter
	budgets              budgets.BudgetStore
	estimator            tokens.Estimator
	pricing              *pricing.Table
	router               routing.Router
	breaker              enforcement.CircuitBreaker
	candidates           routing.Candidates
	sink                 DecisionSink
	logger               *slog.Logger
	closers              []io.Closer
	cache                *exact.Runtime
	semantic             *semantic.Runtime
	epoch                invalidation.EpochTracker
	metrics              metrics.Registry
	cacheMetrics         *metrics.CacheMetrics
	telemetry            *metrics.Telemetry
	tracer               *traces.Tracer
	captureRoutingInputs bool
	policyConfigSHA      string
	pricingConfigSHA     string
	routerConfigVersion  string
	featureSchemaVersion uint32
	workflowHasher       *metadata.Hasher
	dedupeCache          *exact.Runtime
	workflowOptimization WorkflowOptimization
	optimizationMu       sync.RWMutex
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
	dedupeCache, err := exact.NewRuntime(exact.NewMemoryStore(4096), exact.RuntimeOptions{
		MaxEntryBytes: 1 << 20,
		DefaultTTL:    5 * time.Minute,
		Workers:       1,
		QueueCapacity: 64,
		Logger:        opts.Logger,
	})
	if err != nil {
		return nil, fmt.Errorf("pipeline: workflow dedupe cache: %w", err)
	}
	closers = append(closers, dedupeCache)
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
	policyVersion := opts.Router.PolicyVersion()
	pricingVersion := opts.Pricing.Version()
	featureSchemaVersion := routing.DefaultFeatureSchemaVersion
	if dr, ok := opts.Router.(*routing.DeterministicRouter); ok && dr.Policy() != nil {
		featureSchemaVersion = dr.Policy().FeatureSchemaVersion()
	}
	_, noopDecisionSink := opts.Sink.(noopSink)
	pipe := &Pipeline{
		tenants:              opts.Tenants,
		rateLimiter:          opts.RateLimiter,
		budgets:              opts.Budgets,
		estimator:            opts.Estimator,
		pricing:              opts.Pricing,
		router:               opts.Router,
		breaker:              opts.Breaker,
		candidates:           candidates,
		sink:                 opts.Sink,
		logger:               opts.Logger,
		closers:              closers,
		cache:                opts.Cache,
		semantic:             opts.Semantic,
		epoch:                opts.Epoch,
		metrics:              metricsRegistry,
		cacheMetrics:         metrics.NewCacheMetrics(metricsRegistry),
		tracer:               opts.Tracer,
		captureRoutingInputs: !noopDecisionSink,
		policyConfigSHA:      sha256Text(policyVersion),
		pricingConfigSHA:     sha256Text(pricingVersion),
		routerConfigVersion:  "router-" + policyVersion,
		featureSchemaVersion: featureSchemaVersion,
		workflowHasher:       opts.WorkflowHasher,
		dedupeCache:          dedupeCache,
		workflowOptimization: opts.WorkflowOptimization,
	}
	if pipe.workflowHasher == nil {
		pipe.workflowHasher = metadata.NewHasherFromEnv()
	}
	if dr, ok := opts.Router.(*routing.DeterministicRouter); ok {
		dr.SetBaseConfigSHA(pipe.policyConfigSHA)
	}
	if tel, ok := metricsRegistry.(*metrics.Telemetry); ok {
		pipe.telemetry = tel
	}
	if pipe.telemetry != nil && pipe.breaker != nil {
		for _, candidate := range candidates {
			pipe.telemetry.SetBreakerState(candidate.Provider, candidate.Model, string(pipe.breaker.State(candidate.Provider, candidate.Model)))
		}
	}
	return pipe, nil
}

// TenantStore exposes the authenticated tenant registry for tenant-scoped APIs.
func (p *Pipeline) TenantStore() authorization.TenantStore {
	if p == nil {
		return nil
	}
	return p.tenants
}

// DecisionSink exposes the configured policy decision sink.
func (p *Pipeline) DecisionSink() DecisionSink {
	if p == nil {
		return nil
	}
	return p.sink
}

// Router exposes the configured routing implementation.
func (p *Pipeline) Router() routing.Router {
	if p == nil {
		return nil
	}
	return p.router
}

// SetWorkflowOptimization attaches the workflow optimization runtime.
func (p *Pipeline) SetWorkflowOptimization(opt WorkflowOptimization) {
	if p == nil {
		return
	}
	p.optimizationMu.Lock()
	p.workflowOptimization = opt
	p.optimizationMu.Unlock()
}

func (p *Pipeline) workflowOptimizer() WorkflowOptimization {
	if p == nil {
		return nil
	}
	p.optimizationMu.RLock()
	opt := p.workflowOptimization
	p.optimizationMu.RUnlock()
	return opt
}

func (p *Pipeline) policyConfigSHAForDecision(decision routing.Decision) string {
	if p != nil {
		if dr, ok := p.router.(*routing.DeterministicRouter); ok {
			if sha := dr.PolicyConfigSHA256(); sha != "" && dr.PolicyVersion() == decision.PolicyVersion {
				return sha
			}
		}
	}
	if p == nil {
		return ""
	}
	return p.policyConfigSHA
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

// BuildOptions configures optional pipeline wiring.
type BuildOptions struct {
	Sink      DecisionSink
	Telemetry *metrics.Telemetry
	Tracer    *traces.Tracer
}

// BuildFromEnv loads tenant, pricing, and policy config files from their
// CONFIG_*_PATH environment variables and wires default in-memory stores.
func BuildFromEnv(logger *slog.Logger) (*Pipeline, error) {
	return BuildFromEnvWithOptions(logger, BuildOptions{})
}

// BuildFromEnvWithOptions is BuildFromEnv with optional sink wiring.
func BuildFromEnvWithOptions(logger *slog.Logger, buildOpts BuildOptions) (*Pipeline, error) {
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
	var tracerProvider trace.TracerProvider
	if buildOpts.Tracer != nil {
		tracerProvider = buildOpts.Tracer.TracerProvider()
	}
	advisorClient, err := client.NewFromEnvWithObservability(tracerProvider, buildOpts.Telemetry)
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
	sink := buildOpts.Sink
	if sink == nil {
		sink = noopSink{}
	}
	var metricsRegistry metrics.Registry
	if buildOpts.Telemetry != nil {
		metricsRegistry = buildOpts.Telemetry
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
		Sink:        sink,
		Logger:      logger,
		Cache:       cacheRuntime,
		Semantic:    semanticRuntime,
		Epoch:       epochTracker,
		Metrics:     metricsRegistry,
		Tracer:      buildOpts.Tracer,
	})
	if err != nil {
		return nil, err
	}
	pipe.policyConfigSHA, pipe.routerConfigVersion = configFileHashAndVersion(strings.TrimSpace(os.Getenv(routing.EnvPolicyPath)))
	pipe.pricingConfigSHA, _ = configFileHashAndVersion(strings.TrimSpace(os.Getenv(pricing.EnvPricingPath)))
	if pipe.policyConfigSHA == "" {
		pipe.policyConfigSHA = sha256Text(router.PolicyVersion())
	}
	if dr, ok := pipe.router.(*routing.DeterministicRouter); ok {
		dr.SetBaseConfigSHA(pipe.policyConfigSHA)
	}
	if pipe.pricingConfigSHA == "" {
		pipe.pricingConfigSHA = sha256Text(priceTable.Version())
	}
	if rp, ok := router.Policy(), true; ok && rp != nil {
		pipe.featureSchemaVersion = rp.FeatureSchemaVersion()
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

func sha256Text(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func configFileHashAndVersion(path string) (string, string) {
	if path == "" {
		return "", ""
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", ""
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	return digest, "policy-" + digest[:16]
}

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
		p.emit(ctx, PolicyDecision{
			Stage: "admin_cache_invalidate", Allowed: false, TenantID: tenantID,
			Reason: "invalidate_failed", CacheScope: string(scope), CacheTarget: target,
			ErrorCode: "cache_invalidation_failed",
		})
		return "", err
	}
	p.emit(ctx, PolicyDecision{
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
		p.emit(ctx, decision)
	}
	return bumped, nil
}

func (p *Pipeline) emit(ctx context.Context, decision PolicyDecision) {
	if p == nil || p.sink == nil {
		return
	}
	decision = enrichWorkflowDecision(ctx, decision)
	if decision.Timestamp.IsZero() {
		decision.Timestamp = time.Now().UTC()
	}
	span := p.startStage(ctx, "stage.event_enqueue")
	p.sink.Record(decision)
	p.endStage(span, nil)
}

func (p *Pipeline) emitStrict(ctx context.Context, decision PolicyDecision) {
	if p == nil || p.sink == nil {
		return
	}
	decision = enrichWorkflowDecision(ctx, decision)
	if decision.Timestamp.IsZero() {
		decision.Timestamp = time.Now().UTC()
	}
	span := p.startStage(ctx, "stage.event_enqueue")
	if strict, ok := p.sink.(StrictDecisionSink); ok {
		if err := strict.RecordStrict(decision); err != nil {
			if reporter, ok := p.sink.(AuditGapReporter); ok {
				reporter.RecordAuditGap(decision.RequestID, decision.TenantID)
			}
			p.endStage(span, err)
			return
		}
		p.endStage(span, nil)
		return
	}
	p.sink.Record(decision)
	p.endStage(span, nil)
}

func enrichWorkflowDecision(ctx context.Context, decision PolicyDecision) PolicyDecision {
	if ctx == nil || decision.WorkflowID != "" {
		return decision
	}
	wf, ok := ctx.Value(workflowContextKey{}).(workflowContext)
	if !ok || wf.workflowID == "" {
		return decision
	}
	decision.WorkflowID = wf.workflowID
	decision.TaskID = wf.taskID
	decision.AgentID = wf.agentID
	decision.ExecutionID = wf.executionID
	decision.ParentExecutionID = wf.parentExecutionID
	decision.InputHash = wf.inputHash
	if len(wf.messageHashes) > 0 {
		decision.MessageHashes = append([]WorkflowMessageHash(nil), wf.messageHashes...)
	}
	return decision
}

func (p *Pipeline) routingStrategy() string {
	if p != nil && p.router != nil {
		if sr, ok := p.router.(interface{ Strategy() string }); ok {
			return sr.Strategy()
		}
	}
	return ""
}

func (p *Pipeline) startStage(ctx context.Context, name string) trace.Span {
	if p == nil || p.tracer == nil {
		return nil
	}
	_, span := p.tracer.Start(ctx, name)
	return span
}

func (p *Pipeline) endStage(span trace.Span, err error) {
	if span == nil {
		return
	}
	traces.End(span, err)
}

func (p *Pipeline) observeIdentity(ctx context.Context, tenant string) {
	if p == nil {
		return
	}
	if p.telemetry != nil {
		metrics.SetRequestTenant(ctx, tenant)
	}
	if p.tracer != nil {
		traces.SetAttributes(ctx, traces.AttrTenantID.String(tenant))
	}
}

func (p *Pipeline) observeRoute(ctx context.Context, decision routing.Decision) {
	if p == nil {
		return
	}
	strategy := p.routingStrategy()
	if p.telemetry != nil {
		metrics.SetRequestRoute(ctx, decision.Provider, decision.Model, strategy)
	}
	if p.tracer != nil {
		traces.SetAttributes(ctx,
			traces.AttrProvider.String(decision.Provider),
			traces.AttrModel.String(decision.Model),
			traces.AttrDecisionStrategy.String(strategy),
		)
	}
}

func (p *Pipeline) observeCache(ctx context.Context, outcome string) {
	if p == nil {
		return
	}
	if p.telemetry != nil {
		metrics.SetRequestCacheOutcome(ctx, outcome)
	}
	if p.tracer != nil {
		traces.SetAttributes(ctx, traces.AttrCacheOutcome.String(outcome))
	}
}

func (p *Pipeline) cacheHit(ctx context.Context, tenant, layer string) {
	p.cacheMetrics.Hit(tenant, layer)
	p.observeCache(ctx, "hit_"+layer)
}

func (p *Pipeline) cacheMiss(ctx context.Context, tenant, layer, reason string) {
	p.cacheMetrics.Miss(tenant, layer, reason)
	p.observeCache(ctx, "miss_"+layer)
}

func (p *Pipeline) cacheSkip(ctx context.Context, tenant, reason string) {
	p.cacheMetrics.Skip(tenant, reason)
	p.observeCache(ctx, "skip")
}

func (p *Pipeline) cacheBypass(ctx context.Context, tenant, reason string) {
	p.cacheMetrics.Bypass(tenant, reason)
	p.observeCache(ctx, "bypass")
}

func (p *Pipeline) observeBudgetReserved(micros int64) {
	if p != nil && p.telemetry != nil {
		p.telemetry.BudgetReserved(micros)
	}
}

func (p *Pipeline) observeBudgetSettled(micros int64) {
	if p != nil && p.telemetry != nil {
		p.telemetry.BudgetSettled(micros)
	}
}

func (p *Pipeline) observeBreakerState(provider, model string) {
	if p != nil && p.telemetry != nil && p.breaker != nil {
		p.telemetry.SetBreakerState(provider, model, string(p.breaker.State(provider, model)))
	}
}

func (p *Pipeline) buildRoutingInputs(meta metadata.RequestMeta, identity authorization.Identity, requestedModel string, decision routing.Decision, excluded map[string]bool, req *interfaces.Request, est tokens.Estimate) *RoutingInputs {
	featureVersion := p.featureSchemaVersion
	if featureVersion == 0 {
		featureVersion = routing.DefaultFeatureSchemaVersion
	}
	policyVersion := decision.PolicyVersion
	if policyVersion == "" {
		policyVersion = p.policyConfigSHA
	}
	features := FeatureSnapshot{
		FeatureSchemaVersion:       featureVersion,
		PromptTokensLowerBound:     uint32(maxNonNegative(est.PromptTokens)),
		PromptTokensUpperBound:     uint32(maxNonNegative(est.PromptTokens)),
		CompletionTokensLowerBound: uint32(maxNonNegative(est.CompletionTokens)),
		CompletionTokensUpperBound: uint32(maxNonNegative(est.CompletionTokens)),
		MessageCount:               uint32(maxNonNegative(meta.MessageCount)),
		LengthBucket:               featureLengthBucket(est.PromptTokens + est.CompletionTokens),
		TenantTags:                 append([]string(nil), meta.Tags...),
	}
	requiredContext := meta.EstimatedPromptTokens + meta.EstimatedCompletionTokens
	advisorProvider, advisorModel := decision.Provider, decision.Model
	if decision.AdvisorMode == "shadow" && decision.AdvisorRecommendedProvider != "" {
		advisorProvider = decision.AdvisorRecommendedProvider
		advisorModel = decision.AdvisorRecommendedModel
	}
	policyConfigSHA := p.policyConfigSHAForDecision(decision)
	inputs := &RoutingInputs{
		RequestedModel: requestedModel,
		MLEligible:     p.isMLAssisted(),
		Features:       features,
		AdvisorRecommendation: AdvisorRecommendationInput{
			Provider: advisorProvider, Model: advisorModel,
			Confidence: decision.Confidence, AdvisorModelVersion: decision.ModelVersion,
			AdvisorUsed: decision.AdvisorUsed, AdvisorMode: decision.AdvisorMode,
			CounterfactualCostMicros: decision.CounterfactualCostMicros,
		},
		PolicyVersion:        policyVersion,
		PricingVersion:       p.pricing.Version(),
		FeatureSchemaVersion: featureVersion,
		RouterConfigVersion:  "router-" + policyVersion,
		PolicyConfigSHA256:   policyConfigSHA,
		PricingConfigSHA256:  p.pricingConfigSHA,
	}
	if inputs.RouterConfigVersion == "" {
		inputs.RouterConfigVersion = "router-" + policyVersion
	}
	if inputs.PolicyConfigSHA256 == "" {
		inputs.PolicyConfigSHA256 = sha256Text(policyVersion)
	}
	if inputs.PricingConfigSHA256 == "" {
		inputs.PricingConfigSHA256 = sha256Text(p.pricing.Version())
	}
	candidates := p.candidateSet(excluded)
	for _, candidate := range candidates {
		if candidate.Model == "" || candidate.Provider == "" {
			continue
		}
		if !routingModelAllowed(meta.AllowedModels, candidate.Model) {
			continue
		}
		contextWindow := candidate.ContextWindow
		if contextWindow == 0 {
			if dr, ok := p.router.(*routing.DeterministicRouter); ok && dr.Policy() != nil {
				contextWindow = dr.Policy().ContextWindow(candidate.Model)
			}
		}
		if contextWindow > 0 && requiredContext > contextWindow {
			continue
		}
		state := "closed"
		if candidate.Open || (p.breaker != nil && !p.breaker.Available(candidate.Provider, candidate.Model)) {
			state = "open"
		}
		cost, _ := p.candidateCost(candidate, meta.EstimatedPromptTokens, req.Params.MaxTokens)
		inputs.Candidates = append(inputs.Candidates, RoutingCandidateInput{
			Provider: candidate.Provider, Model: candidate.Model,
			EstCostMicros: cost, BreakerState: state,
		})
	}
	return inputs
}

func maxNonNegative(v int) int {
	if v < 0 {
		return 0
	}
	return v
}

func routingModelAllowed(allowed []string, model string) bool {
	if len(allowed) == 0 {
		return true
	}
	for _, candidate := range allowed {
		if candidate == "*" || candidate == model {
			return true
		}
	}
	return false
}

func featureLengthBucket(total int) string {
	switch {
	case total >= 32768:
		return "EXTENDED"
	case total >= 8192:
		return "LONG"
	case total >= 1024:
		return "MEDIUM"
	default:
		return "SHORT"
	}
}

func classifyErrorKind(err error, clientClosed bool) string {
	if clientClosed {
		return string(interfaces.ErrorCanceled)
	}
	if err == nil {
		return ""
	}
	if pe := interfaces.NormalizeError(nil, err); pe != nil {
		return string(pe.Kind)
	}
	return "unknown"
}

func (p *Pipeline) lookupWorkflowDedupe(
	ctx context.Context,
	req *interfaces.Request,
	meta metadata.RequestMeta,
	identity authorization.Identity,
	decision routing.Decision,
	requestedModel string,
	env RequestEnvelope,
	runtime *exact.Runtime,
) (cacheHit bool, cachedEntry *exact.Entry, cacheKey string, cacheWrite bool, cacheTTL time.Duration, savedCost int64, cacheOutcome, cacheSkipReason string) {
	header := ""
	if env.HTTPRequest != nil {
		header = env.HTTPRequest.Header.Get(exact.CacheHeader)
	}
	policy := tenantCachePolicy(identity.Tenant)
	policy.Enabled = true
	policy.NonDeterministic = true
	policy.AllowTools = true
	cacheDecision := exact.Evaluate(req, policy, header, runtime.DefaultTTL, runtime.MaxEntryBytes)
	if !cacheDecision.Cacheable {
		if cacheDecision.Bypass {
			p.cacheBypass(ctx, identity.TenantID, cacheDecision.Reason)
			return false, nil, "", false, 0, 0, "bypass", cacheDecision.Reason
		}
		p.cacheSkip(ctx, identity.TenantID, cacheDecision.Reason)
		return false, nil, "", false, 0, 0, "skip", cacheDecision.Reason
	}
	epoch := "workflow"
	if p.epoch != nil {
		if scoped, ok := p.epoch.(invalidation.ScopedEpochTracker); ok {
			if value := scoped.EpochFor(ctx, identity.TenantID, requestedModel, decision.PolicyVersion); value != "" {
				epoch = value
			}
		} else if value := p.epoch.Epoch(identity.TenantID); value != "" {
			epoch = value
		}
	}
	key, keyErr := exact.BuildWorkflowKeyFromRequest(identity.TenantID, meta.WorkflowID, "", epoch, requestedModel, decision.PolicyVersion, req)
	if keyErr != nil {
		p.cacheSkip(ctx, identity.TenantID, "key_error")
		return false, nil, "", false, 0, 0, "skip", "key_error"
	}
	cacheTTL = cacheDecision.TTL
	cacheWrite = cacheDecision.Populate
	cacheKey = key
	if cacheDecision.Lookup {
		entry, ok := runtime.Get(ctx, key)
		if !ok {
			p.cacheMiss(ctx, identity.TenantID, "exact", "miss")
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
					p.cacheMiss(ctx, identity.TenantID, "exact", "stale_model_not_allowed")
					p.emit(ctx, PolicyDecision{
						Stage: "cache_recheck", Allowed: false, RequestID: meta.RequestID,
						TenantID: identity.TenantID, KeyID: identity.KeyID,
						Model: served, ErrorCode: code, Reason: "stale_model_not_allowed",
					})
				} else {
					cacheHit = true
					cachedEntry = entry
					cacheOutcome = "exact"
					savedCost = p.savedCostEstimate(served, entry.Usage, 0)
					p.cacheHit(ctx, identity.TenantID, "exact")
					p.cacheMetrics.SavedCost(identity.TenantID, savedCost)
					p.emit(ctx, PolicyDecision{
						Stage: "cache_hit", Allowed: true, RequestID: meta.RequestID,
						TenantID: identity.TenantID, KeyID: identity.KeyID,
						Provider: decision.Provider, Model: served,
						PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
						CostMicros: 0, ActualCostMicros: 0,
						SavedCostEstimateMicros: savedCost, Reason: "exact_hit", CacheScope: "workflow",
					})
				}
			} else {
				p.cacheMiss(ctx, identity.TenantID, "exact", "missing_model")
			}
		}
	}
	return cacheHit, cachedEntry, cacheKey, cacheWrite, cacheTTL, savedCost, cacheOutcome, cacheSkipReason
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
	cacheRuntime      *exact.Runtime
	workflowDedupe    bool
	savedCostEstimate int64
	semanticPopulate  *semantic.PopulateInput
	cacheOutcome      string
	cacheSkipReason   string
}

func (p *Pipeline) prepare(ctx context.Context, req *interfaces.Request, dryRun bool) (*prepared, error) {
	if !dryRun {
		if gate, ok := p.sink.(AuditGate); ok {
			if err := gate.PreflightAudit(); err != nil {
				if p.telemetry != nil {
					p.telemetry.GovernanceRejection("audit_unavailable")
				}
				return nil, &StageError{
					Stage: "audit", Err: err, Status: http.StatusServiceUnavailable,
					ErrType: "server_error", ErrorCode: "audit_unavailable",
					Message: "audit pipeline unavailable",
				}
			}
		}
	}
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
		p.emit(ctx, PolicyDecision{Stage: "authenticate", Allowed: false, ErrorCode: err.Code(), Reason: err.Message})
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

	authnSpan := p.startStage(ctx, "stage.authn")
	// Stage: authenticate.
	apiKey, err := authorization.ParseBearer(env.HTTPRequest.Header.Get("Authorization"))
	if err != nil {
		wrapped := stageError("authenticate", err)
		p.emit(ctx, PolicyDecision{Stage: "authenticate", Allowed: false, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		p.endStage(authnSpan, wrapped)
		return nil, wrapped
	}
	identity, err := p.tenants.Authenticate(ctx, apiKey)
	if err != nil {
		wrapped := stageError("authenticate", err)
		p.emit(ctx, PolicyDecision{Stage: "authenticate", Allowed: false, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		p.endStage(authnSpan, wrapped)
		return nil, wrapped
	}
	p.observeIdentity(ctx, identity.TenantID)
	p.emit(ctx, PolicyDecision{Stage: "authenticate", Allowed: true, TenantID: identity.TenantID, KeyID: identity.KeyID, Reason: "authenticated"})

	// Stage: authorize model.
	requestedModel := req.Model
	if requestedModel == "" {
		requestedModel = facts.Model
	}
	if err := authorization.AuthorizeModel(identity, requestedModel); err != nil {
		wrapped := stageError("authorize_model", err)
		p.emit(ctx, PolicyDecision{Stage: "authorize_model", Allowed: false, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		p.endStage(authnSpan, wrapped)
		return nil, wrapped
	}
	p.emit(ctx, PolicyDecision{Stage: "authorize_model", Allowed: true, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, Reason: "allowed"})
	p.endStage(authnSpan, nil)

	// Stage: extract metadata.
	meta, err := metadata.Extract(env.HTTPRequest, facts)
	if err != nil {
		wrapped := &StageError{
			Stage: "extract_meta", Err: err, Status: http.StatusBadRequest,
			ErrType: "invalid_request_error", ErrorCode: "invalid_metadata", Message: err.Error(),
		}
		p.emit(ctx, PolicyDecision{Stage: "extract_meta", Allowed: false, TenantID: identity.TenantID, KeyID: identity.KeyID, ErrorCode: wrapped.Code(), Reason: wrapped.Message})
		return nil, wrapped
	}
	meta = meta.WithIdentity(identity.TenantID, identity.KeyID)
	if meta.RequestID == "" {
		if id := middleware.RequestIDFromContext(ctx); id != "" {
			meta.RequestID = id
		}
	}
	meta.AllowedModels = append([]string(nil), identity.Tenant.AllowedModels...)
	if meta.HasWorkflowHeaders {
		inputs := make([]metadata.MessageInput, 0, len(req.Messages))
		for _, message := range req.Messages {
			extra := make(map[string][]byte, len(message.Extra))
			for k, v := range message.Extra {
				extra[k] = []byte(v)
			}
			inputs = append(inputs, metadata.MessageInput{
				Role:    message.Role,
				Content: []byte(message.Content),
				Extra:   extra,
			})
		}
		hashes, inputHash := p.workflowHasher.HashMessages(identity.TenantID, inputs)
		meta.MessageHashes = hashes
		meta.InputHash = inputHash
		hashesCopy := make([]WorkflowMessageHash, 0, len(hashes))
		for _, h := range hashes {
			hashesCopy = append(hashesCopy, WorkflowMessageHash{Hash: h.Hash, Tokens: h.Tokens})
		}
		executionID := meta.ExecutionID
		if executionID == "" {
			executionID = meta.RequestID
		}
		taskID := meta.TaskID
		if taskID == "" {
			taskID = executionID
		}
		ctx = context.WithValue(ctx, workflowContextKey{}, workflowContext{
			workflowID:        meta.WorkflowID,
			taskID:            taskID,
			agentID:           meta.AgentID,
			executionID:       executionID,
			parentExecutionID: meta.ParentExecutionID,
			inputHash:         inputHash,
			messageHashes:     hashesCopy,
		})
	}
	p.emit(ctx, PolicyDecision{Stage: "extract_meta", Allowed: true, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, Reason: "extracted"})

	// Estimate is computed for the requested model before rate limiting so the
	// token-per-minute limiter can charge the conservative upper bound.
	est := p.estimator.Estimate(requestedModel, req.Messages, req.Params.MaxTokens)
	meta.EstimatedPromptTokens = est.PromptTokens
	meta.EstimatedCompletionTokens = est.CompletionTokens

	// Stage: rate limit.
	if !dryRun {
		rateSpan := p.startStage(ctx, "stage.rate_limit")
		decision, err := p.rateLimiter.Allow(ctx, identity.TenantID, identity.KeyID, est.TotalTokens())
		if err != nil {
			wrapped := stageError("rate_limit", err)
			p.emit(ctx, PolicyDecision{Stage: "rate_limit", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
			p.endStage(rateSpan, wrapped)
			return nil, wrapped
		}
		if !decision.Allowed {
			wrapped := stageError("rate_limit", decision.Err())
			p.emit(ctx, PolicyDecision{
				Stage: "rate_limit", Allowed: false, RequestID: meta.RequestID,
				TenantID: identity.TenantID, KeyID: identity.KeyID,
				ErrorCode: wrapped.Code(), Reason: decision.Limit,
			})
			p.endStage(rateSpan, wrapped)
			return nil, wrapped
		}
		p.emit(ctx, PolicyDecision{Stage: "rate_limit", Allowed: true, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Reason: "allowed"})
		p.endStage(rateSpan, nil)
	}

	// Stage: estimate.
	p.emit(ctx, PolicyDecision{
		Stage: "estimate", Allowed: true, RequestID: meta.RequestID,
		TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel,
		EstimatedPromptTokens: est.PromptTokens, EstimatedCompletionTokens: est.CompletionTokens,
		Reason: "upper_bound",
	})

	// Stage: route.
	routeSpan := p.startStage(ctx, "stage.route")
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
			p.emit(ctx, PolicyDecision{Stage: "route", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
			p.endStage(routeSpan, wrapped)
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
			p.emit(ctx, PolicyDecision{Stage: "route", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Model: requestedModel, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
			p.endStage(routeSpan, wrapped)
			return nil, wrapped
		}
	}
	routing.SetDecision(ctx, decision)
	p.observeRoute(ctx, decision)
	p.observeBreakerState(decision.Provider, decision.Model)
	var routingInputs *RoutingInputs
	if p.captureRoutingInputs {
		routingInputs = p.buildRoutingInputs(meta, identity, requestedModel, decision, excluded, req, est)
	}
	routingDecision := PolicyDecision{
		Stage: "route", Allowed: true, RequestID: meta.RequestID,
		TenantID: identity.TenantID, KeyID: identity.KeyID,
		Provider: decision.Provider, Model: decision.Model,
		PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
		Reason: decision.Reason, Strategy: p.routingStrategy(),
		EstimatedPromptTokens: est.PromptTokens, EstimatedCompletionTokens: est.CompletionTokens,
		AdvisorUsed: decision.AdvisorUsed, ModelVersion: decision.ModelVersion,
		AdvisorMode:                decision.AdvisorMode,
		AdvisorRecommendedProvider: decision.AdvisorRecommendedProvider,
		AdvisorRecommendedModel:    decision.AdvisorRecommendedModel,
		CounterfactualCostMicros:   decision.CounterfactualCostMicros,
		FeatureSchemaVersion:       decision.FeatureSchemaVersion,
		Confidence:                 decision.Confidence, FallbackReason: decision.FallbackReason,
		RoutingInputs: routingInputs,
	}
	for _, fb := range decision.Fallbacks {
		routingDecision.FallbackChain = append(routingDecision.FallbackChain, fb.Model)
	}
	p.emit(ctx, routingDecision)
	p.endStage(routeSpan, nil)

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
		p.emit(ctx, PolicyDecision{Stage: "reserve_budget", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Provider: decision.Provider, Model: decision.Model, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		return nil, wrapped
	}

	var (
		cacheHit          bool
		cachedEntry       *exact.Entry
		cacheKey          string
		cacheWrite        bool
		cacheTTL          time.Duration
		cacheRuntime      *exact.Runtime
		savedCostEstimate int64
		semanticPopulate  *semantic.PopulateInput
		cacheOutcome      string
		cacheSkipReason   string
	)
	cacheSpan := p.startStage(ctx, "stage.cache_lookup")
	dedupeActive := false
	workflowDedupe := false
	if !dryRun && meta.WorkflowID != "" {
		if opt := p.workflowOptimizer(); opt != nil {
			dedupeActive = opt.WorkflowDedupeActive(identity.TenantID, meta.WorkflowID, meta.AgentID, meta.TaskID)
		}
	}
	if !dryRun && dedupeActive {
		workflowDedupe = true
		cacheRuntime = p.cache
		if cacheRuntime == nil {
			cacheRuntime = p.dedupeCache
		}
		if cacheRuntime != nil {
			cacheHit, cachedEntry, cacheKey, cacheWrite, cacheTTL, savedCostEstimate, cacheOutcome, cacheSkipReason =
				p.lookupWorkflowDedupe(ctx, req, meta, identity, decision, requestedModel, env, cacheRuntime)
		} else {
			cacheOutcome = "skip"
			cacheSkipReason = "cache_disabled"
		}
	} else if !dryRun && p.cache == nil {
		p.cacheSkip(ctx, identity.TenantID, "cache_disabled")
		cacheOutcome = "skip"
		cacheSkipReason = "cache_disabled"
	}
	if !dryRun && !dedupeActive && p.cache != nil {
		cacheRuntime = p.cache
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
				p.cacheSkip(ctx, identity.TenantID, "epoch_unavailable")
				cacheOutcome = "skip"
				cacheSkipReason = "epoch_unavailable"
				if p.logger != nil {
					p.logger.Debug("cache skipped", "reason", "epoch_unavailable")
				}
			} else {
				cacheTTL = cacheDecision.TTL
				key, keyErr := exact.BuildKeyFromRequest(identity.TenantID, epoch, requestedModel, decision.PolicyVersion, req)
				if keyErr != nil {
					p.cacheSkip(ctx, identity.TenantID, "key_error")
					cacheOutcome = "skip"
					cacheSkipReason = "key_error"
					if p.logger != nil {
						p.logger.Debug("cache key build failed", "err", keyErr)
					}
				} else {
					cacheKey = key
					cacheWrite = cacheDecision.Populate
					if cacheDecision.Lookup {
						entry, ok := p.cache.Get(ctx, key)
						if !ok {
							p.cacheMiss(ctx, identity.TenantID, "exact", "miss")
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
									p.cacheMiss(ctx, identity.TenantID, "exact", "stale_model_not_allowed")
									p.emit(ctx, PolicyDecision{
										Stage: "cache_recheck", Allowed: false, RequestID: meta.RequestID,
										TenantID: identity.TenantID, KeyID: identity.KeyID,
										Model: served, ErrorCode: code, Reason: "stale_model_not_allowed",
									})
								} else {
									cacheHit = true
									cachedEntry = entry
									cacheOutcome = "exact"
									savedCostEstimate = p.savedCostEstimate(served, entry.Usage, cost)
									p.cacheHit(ctx, identity.TenantID, "exact")
									p.cacheMetrics.SavedCost(identity.TenantID, savedCostEstimate)
									p.emit(ctx, PolicyDecision{
										Stage: "cache_hit", Allowed: true, RequestID: meta.RequestID,
										TenantID: identity.TenantID, KeyID: identity.KeyID,
										Provider: decision.Provider, Model: served,
										PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
										CostMicros: 0, ActualCostMicros: 0,
										SavedCostEstimateMicros: savedCostEstimate, Reason: "exact_hit",
									})
								}
							} else {
								p.cacheMiss(ctx, identity.TenantID, "exact", "missing_model")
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
											p.cacheMiss(ctx, identity.TenantID, "semantic", "stale_model_not_allowed")
											p.emit(ctx, PolicyDecision{
												Stage: "cache_recheck", Allowed: false, RequestID: meta.RequestID,
												TenantID: identity.TenantID, KeyID: identity.KeyID,
												Model: served, ErrorCode: code, Reason: "stale_model_not_allowed",
											})
										} else {
											cacheHit = true
											cachedEntry = result.Entry
											cacheOutcome = "semantic"
											savedCostEstimate = p.savedCostEstimate(served, result.Entry.Usage, cost)
											p.cacheHit(ctx, identity.TenantID, "semantic")
											p.cacheMetrics.SavedCost(identity.TenantID, savedCostEstimate)
											p.emit(ctx, PolicyDecision{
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
										p.cacheMiss(ctx, identity.TenantID, "semantic", "missing_model")
									}
								}
								if !cacheHit {
									reason := result.Reason
									if result.Hit {
										reason = "stale_model_not_allowed"
									}
									p.cacheMiss(ctx, identity.TenantID, "semantic", reason)
									p.emit(ctx, PolicyDecision{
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
									p.emit(ctx, PolicyDecision{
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
			p.cacheBypass(ctx, identity.TenantID, cacheDecision.Reason)
			cacheOutcome = "bypass"
			cacheSkipReason = cacheDecision.Reason
			if p.logger != nil {
				p.logger.Debug("cache skipped", "reason", cacheDecision.Reason)
			}
		} else {
			p.cacheSkip(ctx, identity.TenantID, cacheDecision.Reason)
			cacheOutcome = "skip"
			cacheSkipReason = cacheDecision.Reason
			if p.logger != nil {
				p.logger.Debug("cache skipped", "reason", cacheDecision.Reason)
			}
		}
	}
	p.endStage(cacheSpan, nil)
	if !dryRun && cacheRuntime != nil && cacheOutcome == "" {
		cacheOutcome = "miss"
	}
	if cacheHit {
		return &prepared{
			meta: meta, identity: identity, decision: decision,
			routedEst: routedEst, cost: 0,
			cacheHit: cacheHit, cachedEntry: cachedEntry,
			cacheKey: cacheKey, cacheWrite: false, cacheTTL: cacheTTL,
			cacheRuntime:      cacheRuntime,
			workflowDedupe:    workflowDedupe,
			savedCostEstimate: savedCostEstimate,
			cacheOutcome:      cacheOutcome, cacheSkipReason: cacheSkipReason,
		}, nil
	}

	reserveSpan := p.startStage(ctx, "stage.reserve")
	if dryRun {
		p.emit(ctx, PolicyDecision{
			Stage: "reserve_budget", Allowed: true, RequestID: meta.RequestID,
			TenantID: identity.TenantID, KeyID: identity.KeyID,
			Provider: decision.Provider, Model: decision.Model,
			PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
			EstimatedPromptTokens: routedEst.PromptTokens, EstimatedCompletionTokens: routedEst.CompletionTokens,
			EstimatedCostMicros: cost, Reason: "dry_run",
		})
		p.endStage(reserveSpan, nil)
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
		p.observeBreakerState(decision.Provider, decision.Model)
		wrapped := stageError("reserve_budget", exceeded)
		p.emit(ctx, PolicyDecision{Stage: "reserve_budget", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Provider: decision.Provider, Model: decision.Model, EstimatedCostMicros: cost, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		p.endStage(reserveSpan, wrapped)
		return nil, wrapped
	}

	// Stage: reserve budget.
	reservationID, err := p.budgets.Reserve(identity.TenantID, cost)
	if err != nil {
		if p.breaker != nil {
			p.breaker.Record(decision.Provider, decision.Model, enforcement.BreakerOutcome{Err: context.Canceled})
		}
		p.observeBreakerState(decision.Provider, decision.Model)
		wrapped := stageError("reserve_budget", err)
		p.emit(ctx, PolicyDecision{Stage: "reserve_budget", Allowed: false, RequestID: meta.RequestID, TenantID: identity.TenantID, KeyID: identity.KeyID, Provider: decision.Provider, Model: decision.Model, EstimatedCostMicros: cost, ErrorCode: wrapped.Code(), Reason: wrapped.Error()})
		p.endStage(reserveSpan, wrapped)
		return nil, wrapped
	}
	p.observeBudgetReserved(cost)
	p.emit(ctx, PolicyDecision{
		Stage: "reserve_budget", Allowed: true, RequestID: meta.RequestID,
		TenantID: identity.TenantID, KeyID: identity.KeyID,
		Provider: decision.Provider, Model: decision.Model,
		PolicyVersion: decision.PolicyVersion, PricingVersion: p.pricing.Version(),
		EstimatedPromptTokens: routedEst.PromptTokens, EstimatedCompletionTokens: routedEst.CompletionTokens,
		EstimatedCostMicros: cost, ReservedMicros: cost, Reason: "reserved",
	})
	p.endStage(reserveSpan, nil)
	return &prepared{
		meta: meta, identity: identity, decision: decision,
		routedEst: routedEst, cost: cost, reservationID: reservationID,
		cacheKey: cacheKey, cacheWrite: cacheWrite, cacheTTL: cacheTTL,
		cacheRuntime:     cacheRuntime,
		workflowDedupe:   workflowDedupe,
		semanticPopulate: semanticPopulate,
		cacheOutcome:     cacheOutcome, cacheSkipReason: cacheSkipReason,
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
	if prep.meta.HasWorkflowHeaders {
		executionID := prep.meta.ExecutionID
		if executionID == "" {
			executionID = prep.meta.RequestID
		}
		taskID := prep.meta.TaskID
		if taskID == "" {
			taskID = executionID
		}
		hashesCopy := make([]WorkflowMessageHash, 0, len(prep.meta.MessageHashes))
		for _, h := range prep.meta.MessageHashes {
			hashesCopy = append(hashesCopy, WorkflowMessageHash{Hash: h.Hash, Tokens: h.Tokens})
		}
		ctx = context.WithValue(ctx, workflowContextKey{}, workflowContext{
			workflowID:        prep.meta.WorkflowID,
			taskID:            taskID,
			agentID:           prep.meta.AgentID,
			executionID:       executionID,
			parentExecutionID: prep.meta.ParentExecutionID,
			inputHash:         prep.meta.InputHash,
			messageHashes:     hashesCopy,
		})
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
		ctx:               ctx,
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
		cacheRuntime:      prep.cacheRuntime,
		workflowDedupe:    prep.workflowDedupe,
		savedCostEstimate: prep.savedCostEstimate,
		semanticPopulate:  prep.semanticPopulate,
		cacheOutcome:      prep.cacheOutcome,
		cacheSkipReason:   prep.cacheSkipReason,
		started:           time.Now(),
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
	ctx               context.Context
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
	cacheRuntime      *exact.Runtime
	workflowDedupe    bool
	savedCostEstimate int64
	semanticPopulate  *semantic.PopulateInput
	cacheOutcome      string
	cacheSkipReason   string
	started           time.Time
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
	if a == nil || a.cacheHit || a.p == nil {
		return 0
	}
	runtime := a.cacheRuntime
	if runtime == nil {
		runtime = a.p.cache
	}
	if runtime == nil {
		return 0
	}
	if !a.cacheWrite && a.semanticPopulate == nil {
		return 0
	}
	return runtime.MaxEntryBytes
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
	runtime := a.cacheRuntime
	if runtime == nil {
		runtime = a.p.cache
	}
	exactPopulate := runtime != nil && a.cacheWrite && a.cacheKey != ""
	semanticPopulate := a.p.semantic != nil && a.semanticPopulate != nil
	if !exactPopulate && !semanticPopulate {
		return
	}
	now := time.Now().UTC()
	if runtime != nil {
		now = runtime.Now()
	}
	entry := exact.NewEntry(resp, a.model, now)
	if !exact.CacheableFinish(entry.Response.FinishReason) {
		return
	}
	if runtime != nil && runtime.MaxEntryBytes > 0 && len(entry.Response.Content) > runtime.MaxEntryBytes {
		return
	}
	if exactPopulate {
		if a.workflowDedupe && runtime.Store != nil {
			_ = runtime.Store.Set(context.Background(), a.cacheKey, entry, a.cacheTTL)
		} else {
			runtime.Enqueue(a.cacheKey, entry, a.cacheTTL)
		}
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
	ctx := a.ctx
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
	a.p.emit(ctx, PolicyDecision{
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
	ctx := a.ctx
	a.closed = true
	if a.reservationID != "" && a.p.budgets != nil {
		_ = a.p.budgets.Release(a.reservationID)
	}
	a.p.emit(ctx, PolicyDecision{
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
			a.p.emit(ctx, PolicyDecision{
				Stage: "reserve_budget", Allowed: false, RequestID: a.meta.RequestID,
				TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
				Provider: fallback.Provider, Model: fallback.Model,
				EstimatedCostMicros: cost, ErrorCode: wrapped.Code(), Reason: "retry_reserve_failed",
			})
			return nil, false, wrapped
		}
		a.p.observeBudgetReserved(cost)
		a.p.observeBreakerState(fallback.Provider, fallback.Model)
		a.p.emit(ctx, PolicyDecision{
			Stage: "reserve_budget", Allowed: true, RequestID: a.meta.RequestID,
			TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
			Provider: fallback.Provider, Model: fallback.Model,
			PolicyVersion: a.decision.PolicyVersion, PricingVersion: a.p.pricing.Version(),
			EstimatedPromptTokens: a.promptTokens, EstimatedCompletionTokens: completion,
			EstimatedCostMicros: cost, ReservedMicros: cost, Reason: "retry_reserved",
		})
		next := &attempt{
			p: a.p, ctx: a.ctx, meta: a.meta, identity: a.identity,
			requestedModel: a.requestedModel, decision: a.decision,
			provider: fallback.Provider, model: fallback.Model,
			reservationID: reservationID, reservedAmount: cost,
			promptTokens: a.promptTokens, maxTokens: a.maxTokens, hasMaxTokens: a.hasMaxTokens,
			fallbackIdx: a.fallbackIdx, fallbacks: a.fallbacks,
			retried:  true,
			cacheKey: a.cacheKey, cacheWrite: a.cacheWrite,
			cacheTTL: a.cacheTTL, savedCostEstimate: a.savedCostEstimate,
			semanticPopulate: a.semanticPopulate,
			cacheOutcome:     a.cacheOutcome, cacheSkipReason: a.cacheSkipReason,
			started: a.started,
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
	ctx := a.ctx
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	a.closed = true
	a.settled = true
	settleSpan := a.p.startStage(ctx, "stage.settle")
	if err != nil || clientClosed {
		a.settleFailed = true
	}
	if a.cacheHit {
		a.p.emitStrict(ctx, PolicyDecision{
			Stage: "settle", Allowed: true, RequestID: a.meta.RequestID,
			TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
			Provider: a.provider, Model: a.model, PolicyVersion: a.decision.PolicyVersion,
			PricingVersion: a.p.pricing.Version(),
			CostMicros:     0, ActualCostMicros: 0,
			SavedCostEstimateMicros: a.savedCostEstimate, Reason: "cache_hit_settled",
			CacheOutcome: a.cacheOutcome, CacheSkipReason: a.cacheSkipReason,
			ActualPromptTokens: usage.PromptTokens, ActualCompletionTokens: usage.CompletionTokens,
			ProviderStatus: http.StatusOK, LatencyTotal: time.Since(a.started), LatencyProvider: time.Since(a.started),
		})
		a.p.endStage(settleSpan, nil)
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
	var settleFailure error
	if a.reservationID != "" && a.p.budgets != nil {
		if settleErr := a.p.budgets.Settle(a.reservationID, actualCost); settleErr != nil {
			settleOK = false
			settleCode = "settle_failed"
			a.settleFailed = true
			settleFailure = settleErr
		}
	}
	if settleOK {
		a.p.observeBudgetSettled(actualCost)
	}
	reason := "settled"
	if clientClosed {
		reason = "settled_client_closed"
	} else if err != nil {
		reason = "settled_with_error"
	}
	providerStatus := http.StatusOK
	errorKind := ""
	if err != nil || clientClosed {
		providerStatus = 0
		errorKind = classifyErrorKind(err, clientClosed)
	}
	a.p.emitStrict(ctx, PolicyDecision{
		Stage: "settle", Allowed: settleOK, RequestID: a.meta.RequestID,
		TenantID: a.identity.TenantID, KeyID: a.identity.KeyID,
		Provider: a.provider, Model: a.model, PolicyVersion: a.decision.PolicyVersion,
		PricingVersion: a.p.pricing.Version(), ReservedMicros: a.reservedAmount,
		ActualCostMicros: actualCost, ErrorCode: settleCode, Reason: reason,
		CacheOutcome: a.cacheOutcome, CacheSkipReason: a.cacheSkipReason,
		ActualPromptTokens: usage.PromptTokens, ActualCompletionTokens: usage.CompletionTokens,
		Retries: a.fallbackIdx, ProviderStatus: providerStatus, ErrorKind: errorKind,
		LatencyTotal: time.Since(a.started), LatencyProvider: time.Since(a.started),
	})
	if settleFailure != nil {
		a.p.endStage(settleSpan, settleFailure)
	} else {
		a.p.endStage(settleSpan, err)
	}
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
	ctx := a.ctx
	a.closed = true
	if a.reservationID != "" && a.p.budgets != nil {
		_ = a.p.budgets.Release(a.reservationID)
	}
	a.p.emit(ctx, PolicyDecision{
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
	p.observeBreakerState(provider, model)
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
