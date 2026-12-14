// Package budgets implements request budget reservations with daily and
// monthly windows and per-request caps.
package budgets

import (
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// ReservationID identifies a held budget reservation.
type ReservationID string

// Limits are integer micro-dollar budget limits. A zero limit means unlimited.
type Limits struct {
	DailyMicros      int64
	MonthlyMicros    int64
	PerRequestMicros int64
}

// BudgetStore reserves, settles, and releases tenant budget. Implementations
// must be safe for concurrent use.
type BudgetStore interface {
	Reserve(tenant string, amount int64) (ReservationID, error)
	Settle(id ReservationID, actualCost int64) error
	Release(id ReservationID) error
}

var (
	// ErrTenantNotConfigured indicates the tenant has no configured budget.
	ErrTenantNotConfigured = errors.New("budgets: tenant is not configured")
	// ErrReservationNotFound indicates the reservation is unknown or closed.
	ErrReservationNotFound = errors.New("budgets: reservation not found")
	// ErrInvalidAmount indicates a negative amount.
	ErrInvalidAmount = errors.New("budgets: amount must be non-negative")
)

// ExceededError is returned when a reservation would breach a budget limit.
type ExceededError struct {
	Tenant    string
	Scope     string
	Limit     int64
	Spent     int64
	Reserved  int64
	Requested int64
}

func (e *ExceededError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("budgets: tenant %q %s budget exceeded (limit=%d spent=%d reserved=%d requested=%d micros)",
		e.Tenant, e.Scope, e.Limit, e.Spent, e.Reserved, e.Requested)
}

// Code returns the OpenAI error code.
func (e *ExceededError) Code() string { return "budget_exceeded" }

// Type returns the OpenAI error type.
func (e *ExceededError) Type() string { return "insufficient_quota" }

// HTTPStatus returns 402 Payment Required. Budget exhaustion is intentionally
// not 429 so OpenAI SDKs do not retry-storm against a hard limit.
func (e *ExceededError) HTTPStatus() int { return http.StatusPaymentRequired }

// Snapshot reports a tenant's current budget accounting state.
type Snapshot struct {
	DailySpent        int64
	DailyReserved     int64
	MonthlySpent      int64
	MonthlyReserved   int64
	OutstandingCount  int
	OutstandingAmount int64
}

type reservation struct {
	tenant   string
	amount   int64
	dayKey   string
	monthKey string
}

type tenantState struct {
	mu              sync.Mutex
	dayKey          string
	monthKey        string
	dailySpent      int64
	dailyReserved   int64
	monthlySpent    int64
	monthlyReserved int64
}

// MemoryStore is a single-node in-memory BudgetStore. It is not correct for
// multi-replica deployments; use a shared atomic store before horizontal
// scaling.
type MemoryStore struct {
	limits  map[string]Limits
	tenants map[string]*tenantState
	now     func() time.Time

	mu           sync.RWMutex
	reservations map[ReservationID]*reservation
	nextID       atomic.Uint64
}

type storeOptions struct {
	now func() time.Time
}

// Option configures NewMemoryStore.
type Option func(*storeOptions)

// WithClock injects the clock used for daily and monthly window rollover.
func WithClock(now func() time.Time) Option {
	return func(o *storeOptions) {
		if now != nil {
			o.now = now
		}
	}
}

// NewMemoryStore builds an in-memory budget store configured with per-tenant
// limits.
func NewMemoryStore(limits map[string]Limits, opts ...Option) (*MemoryStore, error) {
	var cfg storeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.now == nil {
		cfg.now = time.Now
	}
	store := &MemoryStore{
		limits:       make(map[string]Limits, len(limits)),
		tenants:      make(map[string]*tenantState, len(limits)),
		now:          cfg.now,
		reservations: make(map[ReservationID]*reservation),
	}
	for tenant, limit := range limits {
		if tenant == "" {
			return nil, fmt.Errorf("budgets: tenant id must not be empty")
		}
		if limit.DailyMicros < 0 || limit.MonthlyMicros < 0 || limit.PerRequestMicros < 0 {
			return nil, fmt.Errorf("budgets: tenant %q limits must be non-negative", tenant)
		}
		store.limits[tenant] = limit
		store.tenants[tenant] = &tenantState{}
	}
	return store, nil
}

// Reserve atomically holds amount against the tenant's per-request, daily, and
// monthly limits.
func (s *MemoryStore) Reserve(tenant string, amount int64) (ReservationID, error) {
	if amount < 0 {
		return "", ErrInvalidAmount
	}
	limit, ok := s.limits[tenant]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrTenantNotConfigured, tenant)
	}
	state := s.tenants[tenant]
	now := s.now().UTC()
	dayKey := now.Format("2006-01-02")
	monthKey := now.Format("2006-01")

	state.mu.Lock()
	state.rotate(dayKey, monthKey)

	if exceeds(limit.PerRequestMicros, 0, 0, amount) {
		err := &ExceededError{
			Tenant: tenant, Scope: "per_request", Limit: limit.PerRequestMicros,
			Spent: 0, Reserved: 0, Requested: amount,
		}
		state.mu.Unlock()
		return "", err
	}
	if exceeds(limit.DailyMicros, state.dailySpent, state.dailyReserved, amount) {
		err := &ExceededError{
			Tenant: tenant, Scope: "daily", Limit: limit.DailyMicros,
			Spent: state.dailySpent, Reserved: state.dailyReserved, Requested: amount,
		}
		state.mu.Unlock()
		return "", err
	}
	if exceeds(limit.MonthlyMicros, state.monthlySpent, state.monthlyReserved, amount) {
		err := &ExceededError{
			Tenant: tenant, Scope: "monthly", Limit: limit.MonthlyMicros,
			Spent: state.monthlySpent, Reserved: state.monthlyReserved, Requested: amount,
		}
		state.mu.Unlock()
		return "", err
	}
	state.dailyReserved += amount
	state.monthlyReserved += amount
	state.mu.Unlock()

	id := ReservationID(fmt.Sprintf("res-%d", s.nextID.Add(1)))
	res := &reservation{tenant: tenant, amount: amount, dayKey: dayKey, monthKey: monthKey}
	s.mu.Lock()
	s.reservations[id] = res
	s.mu.Unlock()
	return id, nil
}

// Settle closes a reservation and charges actualCost to the tenant's current
// windows. The reservation's held amount is released even if actualCost is
// smaller.
func (s *MemoryStore) Settle(id ReservationID, actualCost int64) error {
	if actualCost < 0 {
		return ErrInvalidAmount
	}
	s.mu.Lock()
	res, ok := s.reservations[id]
	if ok {
		delete(s.reservations, id)
	}
	s.mu.Unlock()
	if !ok {
		return ErrReservationNotFound
	}
	state := s.tenants[res.tenant]
	if state == nil {
		return fmt.Errorf("%w: %q", ErrTenantNotConfigured, res.tenant)
	}
	now := s.now().UTC()
	state.mu.Lock()
	state.rotate(now.Format("2006-01-02"), now.Format("2006-01"))
	if res.dayKey == state.dayKey {
		state.dailyReserved = subtractClamped(state.dailyReserved, res.amount)
	}
	if res.monthKey == state.monthKey {
		state.monthlyReserved = subtractClamped(state.monthlyReserved, res.amount)
	}
	state.dailySpent += actualCost
	state.monthlySpent += actualCost
	state.mu.Unlock()
	return nil
}

// Release frees a held reservation without charging spend. Releasing an unknown
// or already-closed reservation is a safe no-op.
func (s *MemoryStore) Release(id ReservationID) error {
	s.mu.Lock()
	res, ok := s.reservations[id]
	if ok {
		delete(s.reservations, id)
	}
	s.mu.Unlock()
	if !ok {
		return nil
	}
	state := s.tenants[res.tenant]
	if state == nil {
		return nil
	}
	now := s.now().UTC()
	state.mu.Lock()
	state.rotate(now.Format("2006-01-02"), now.Format("2006-01"))
	if res.dayKey == state.dayKey {
		state.dailyReserved = subtractClamped(state.dailyReserved, res.amount)
	}
	if res.monthKey == state.monthKey {
		state.monthlyReserved = subtractClamped(state.monthlyReserved, res.amount)
	}
	state.mu.Unlock()
	return nil
}

// Outstanding returns the number and total amount of open reservations for a
// tenant. It is intended for leak assertions and tests.
func (s *MemoryStore) Outstanding(tenant string) (int, int64) {
	s.mu.RLock()
	count := 0
	var amount int64
	for _, res := range s.reservations {
		if res.tenant == tenant {
			count++
			amount += res.amount
		}
	}
	s.mu.RUnlock()
	return count, amount
}

// Snapshot returns the tenant's current window totals and open reservations.
func (s *MemoryStore) Snapshot(tenant string) (Snapshot, error) {
	state, ok := s.tenants[tenant]
	if !ok {
		return Snapshot{}, fmt.Errorf("%w: %q", ErrTenantNotConfigured, tenant)
	}
	count, amount := s.Outstanding(tenant)
	now := s.now().UTC()
	state.mu.Lock()
	state.rotate(now.Format("2006-01-02"), now.Format("2006-01"))
	snap := Snapshot{
		DailySpent:        state.dailySpent,
		DailyReserved:     state.dailyReserved,
		MonthlySpent:      state.monthlySpent,
		MonthlyReserved:   state.monthlyReserved,
		OutstandingCount:  count,
		OutstandingAmount: amount,
	}
	state.mu.Unlock()
	return snap, nil
}

func (t *tenantState) rotate(dayKey, monthKey string) {
	if t.dayKey != dayKey {
		t.dayKey = dayKey
		t.dailySpent = 0
		t.dailyReserved = 0
	}
	if t.monthKey != monthKey {
		t.monthKey = monthKey
		t.monthlySpent = 0
		t.monthlyReserved = 0
	}
}

func subtractClamped(value, delta int64) int64 {
	if delta >= value {
		return 0
	}
	return value - delta
}

func exceeds(limit, spent, reserved, requested int64) bool {
	if limit <= 0 {
		return false
	}
	if requested > limit {
		return true
	}
	remaining := limit - requested
	if reserved > remaining {
		return true
	}
	remaining -= reserved
	return spent > remaining
}
