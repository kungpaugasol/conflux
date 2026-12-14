package enforcement

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

// BreakerState is the circuit-breaker state for a provider+model pair.
type BreakerState string

const (
	BreakerClosed   BreakerState = "closed"
	BreakerOpen     BreakerState = "open"
	BreakerHalfOpen BreakerState = "half_open"
)

// BreakerOutcome is the execution outcome reported to a breaker.
type BreakerOutcome struct {
	Err          error
	ClientClosed bool
}

// CircuitBreaker tracks per-provider+model health.
type CircuitBreaker interface {
	State(provider, model string) BreakerState
	Available(provider, model string) bool
	Allow(provider, model string) bool
	Record(provider, model string, outcome BreakerOutcome)
}

// BreakerConfig configures breakers.
type BreakerConfig struct {
	FailureRateThreshold float64
	MinRequests          int
	ConsecutiveFailures  int
	RollingWindow        time.Duration
	Cooldown             time.Duration
	HalfOpenMaxProbes    int
}

type breakerOptions struct {
	now func() time.Time
}

// BreakerOption configures NewMemoryBreaker.
type BreakerOption func(*breakerOptions)

// WithBreakerClock injects the breaker clock.
func WithBreakerClock(now func() time.Time) BreakerOption {
	return func(o *breakerOptions) {
		if now != nil {
			o.now = now
		}
	}
}

type breakerEvent struct {
	at      time.Time
	failure bool
}

type breakerEntry struct {
	state               BreakerState
	events              []breakerEvent
	head                int
	failureCount        int
	openedAt            time.Time
	probesInFlight      int
	consecutiveFailures int
}

func (e *breakerEntry) resetEvents() {
	e.events = nil
	e.head = 0
	e.failureCount = 0
}

func (e *breakerEntry) pruneEvents(cutoff time.Time) {
	n := len(e.events)
	for e.head < n && e.events[e.head].at.Before(cutoff) {
		if e.events[e.head].failure {
			e.failureCount--
		}
		e.head++
	}
	if e.head > 0 && (e.head == n || (e.head >= 1024 && e.head*2 >= n)) {
		remaining := n - e.head
		copy(e.events[:remaining], e.events[e.head:])
		e.events = e.events[:remaining]
		e.head = 0
	}
}

func (e *breakerEntry) appendEvent(event breakerEvent) {
	e.events = append(e.events, event)
	if event.failure {
		e.failureCount++
	}
}

// MemoryBreaker is an in-memory CircuitBreaker with rolling failure rate,
// consecutive failure threshold, cooldown, and half-open probes.
type MemoryBreaker struct {
	mu      sync.Mutex
	cfg     BreakerConfig
	entries map[string]*breakerEntry
	now     func() time.Time
}

// NewMemoryBreaker builds a breaker registry.
func NewMemoryBreaker(cfg BreakerConfig, opts ...BreakerOption) (*MemoryBreaker, error) {
	options := breakerOptions{now: time.Now}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if cfg.FailureRateThreshold == 0 {
		cfg.FailureRateThreshold = 0.5
	}
	if math.IsNaN(cfg.FailureRateThreshold) || cfg.FailureRateThreshold < 0 || cfg.FailureRateThreshold > 1 {
		return nil, fmt.Errorf("enforcement: breaker failure rate threshold must be in (0,1]")
	}
	if cfg.MinRequests == 0 {
		cfg.MinRequests = 5
	}
	if cfg.ConsecutiveFailures == 0 {
		cfg.ConsecutiveFailures = 3
	}
	if cfg.RollingWindow == 0 {
		cfg.RollingWindow = time.Minute
	}
	if cfg.Cooldown == 0 {
		cfg.Cooldown = 30 * time.Second
	}
	if cfg.HalfOpenMaxProbes == 0 {
		cfg.HalfOpenMaxProbes = 1
	}
	if cfg.MinRequests < 0 || cfg.ConsecutiveFailures < 0 || cfg.RollingWindow < 0 || cfg.Cooldown < 0 || cfg.HalfOpenMaxProbes < 0 {
		return nil, fmt.Errorf("enforcement: breaker config values must be non-negative")
	}
	return &MemoryBreaker{
		cfg:     cfg,
		entries: make(map[string]*breakerEntry),
		now:     options.now,
	}, nil
}

func breakerKey(provider, model string) string {
	return provider + "\x00" + model
}

func (b *MemoryBreaker) entryLocked(provider, model string) *breakerEntry {
	key := breakerKey(provider, model)
	entry, ok := b.entries[key]
	if !ok {
		entry = &breakerEntry{state: BreakerClosed}
		b.entries[key] = entry
	}
	return entry
}

func (b *MemoryBreaker) refreshLocked(entry *breakerEntry, now time.Time) {
	if entry.state == BreakerOpen && !now.Before(entry.openedAt.Add(b.cfg.Cooldown)) {
		entry.state = BreakerHalfOpen
		entry.probesInFlight = 0
	}
}

// State returns the current breaker state, advancing open->half-open after
// cooldown.
func (b *MemoryBreaker) State(provider, model string) BreakerState {
	if b == nil {
		return BreakerClosed
	}
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.entries[breakerKey(provider, model)]
	if !ok {
		return BreakerClosed
	}
	b.refreshLocked(entry, now)
	return entry.state
}

// Available reports whether a route may target provider+model without
// consuming a half-open probe.
func (b *MemoryBreaker) Available(provider, model string) bool {
	if b == nil {
		return true
	}
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.entries[breakerKey(provider, model)]
	if !ok {
		return true
	}
	b.refreshLocked(entry, now)
	switch entry.state {
	case BreakerOpen:
		return false
	case BreakerHalfOpen:
		return entry.probesInFlight < b.cfg.HalfOpenMaxProbes
	default:
		return true
	}
}

// Allow acquires permission to execute against provider+model. In half-open
// state it consumes a limited probe slot.
func (b *MemoryBreaker) Allow(provider, model string) bool {
	if b == nil {
		return true
	}
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.entries[breakerKey(provider, model)]
	if !ok {
		return true
	}
	b.refreshLocked(entry, now)
	switch entry.state {
	case BreakerOpen:
		return false
	case BreakerHalfOpen:
		if entry.probesInFlight >= b.cfg.HalfOpenMaxProbes {
			return false
		}
		entry.probesInFlight++
		return true
	default:
		return true
	}
}

// Record updates breaker state. Only 5xx, timeout, network, and 429 failures
// count; 4xx client errors and client cancellations are ignored.
func (b *MemoryBreaker) Record(provider, model string, outcome BreakerOutcome) {
	if b == nil {
		return
	}
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entryLocked(provider, model)
	b.refreshLocked(entry, now)

	if outcome.ClientClosed {
		if entry.state == BreakerHalfOpen && entry.probesInFlight > 0 {
			entry.probesInFlight--
		}
		return
	}
	success := outcome.Err == nil
	if !success && !IsCountableFailure(outcome.Err) {
		if entry.state == BreakerHalfOpen && entry.probesInFlight > 0 {
			entry.probesInFlight--
		}
		return
	}

	switch entry.state {
	case BreakerOpen:
		return
	case BreakerHalfOpen:
		if entry.probesInFlight > 0 {
			entry.probesInFlight--
		}
		if !success {
			entry.state = BreakerOpen
			entry.openedAt = now
			entry.resetEvents()
			entry.consecutiveFailures = 0
			entry.probesInFlight = 0
			return
		}
		entry.state = BreakerClosed
		entry.resetEvents()
		entry.consecutiveFailures = 0
		entry.probesInFlight = 0
	case BreakerClosed:
		if success {
			entry.consecutiveFailures = 0
		} else {
			entry.consecutiveFailures++
		}
		cutoff := now.Add(-b.cfg.RollingWindow)
		entry.pruneEvents(cutoff)
		entry.appendEvent(breakerEvent{at: now, failure: !success})
		total := len(entry.events) - entry.head
		failures := entry.failureCount
		rateTripped := b.cfg.MinRequests > 0 && total >= b.cfg.MinRequests &&
			float64(failures)/float64(total) >= b.cfg.FailureRateThreshold
		consecutiveTripped := b.cfg.ConsecutiveFailures > 0 && entry.consecutiveFailures >= b.cfg.ConsecutiveFailures
		if rateTripped || consecutiveTripped {
			entry.state = BreakerOpen
			entry.openedAt = now
			entry.resetEvents()
			entry.consecutiveFailures = 0
			entry.probesInFlight = 0
		}
	}
}

// IsCountableFailure reports whether err counts toward breaker failure stats.
func IsCountableFailure(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var pe *interfaces.ProviderError
	if errors.As(err, &pe) && pe != nil {
		switch pe.Kind {
		case interfaces.ErrorUpstream4xx, interfaces.ErrorCanceled:
			return false
		case interfaces.ErrorUpstream5xx, interfaces.ErrorTimeout, interfaces.ErrorNetwork, interfaces.ErrorRateLimited:
			return true
		default:
			return true
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return true
}
