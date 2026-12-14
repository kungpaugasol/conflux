package metrics

import (
	"context"
	"sync/atomic"
	"time"
)

// RequestState carries bounded per-request label values populated by the
// governance pipeline and engine. It is request-scoped and never exported
// directly.
type RequestState struct {
	TenantID         string
	Provider         string
	Model            string
	CacheOutcome     string
	DecisionStrategy string
	providerNanos    atomic.Int64
}

type requestStateKey struct{}

// WithRequestState attaches a request state slot to ctx.
func WithRequestState(ctx context.Context) (context.Context, *RequestState) {
	if ctx == nil {
		ctx = context.Background()
	}
	state := &RequestState{}
	return context.WithValue(ctx, requestStateKey{}, state), state
}

// RequestStateFromContext returns the request state stored in ctx, if any.
func RequestStateFromContext(ctx context.Context) *RequestState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(requestStateKey{}).(*RequestState)
	return state
}

// SetRequestTenant records the authenticated tenant for optional labels/traces.
func SetRequestTenant(ctx context.Context, tenant string) {
	if state := RequestStateFromContext(ctx); state != nil {
		state.TenantID = tenant
	}
}

// SetRequestRoute records the routed provider, model, and decision strategy.
func SetRequestRoute(ctx context.Context, provider, model, strategy string) {
	if state := RequestStateFromContext(ctx); state != nil {
		state.Provider = provider
		state.Model = model
		state.DecisionStrategy = strategy
	}
}

// SetRequestCacheOutcome records the bounded cache outcome label.
func SetRequestCacheOutcome(ctx context.Context, outcome string) {
	if state := RequestStateFromContext(ctx); state != nil {
		state.CacheOutcome = outcome
	}
}

// RecordProviderDuration accumulates upstream provider time for overhead math.
func RecordProviderDuration(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	if state := RequestStateFromContext(ctx); state != nil {
		state.providerNanos.Add(int64(d))
	}
}

// ProviderDuration returns accumulated provider time.
func (s *RequestState) ProviderDuration() time.Duration {
	if s == nil {
		return 0
	}
	return time.Duration(s.providerNanos.Load())
}
