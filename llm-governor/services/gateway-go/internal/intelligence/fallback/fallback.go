package fallback

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrUnavailable is the sentinel returned whenever advisory intelligence
// cannot be used. Callers must treat it as a silent fallback trigger and never
// fail the governed request because of it.
var ErrUnavailable = errors.New("intelligence: advisory unavailable")

// Error carries a machine-readable fallback reason and an optional cause while
// still matching ErrUnavailable through errors.Is.
type Error struct {
	Reason string
	Cause  error
}

func (e *Error) Error() string {
	if e == nil {
		return ErrUnavailable.Error()
	}
	if e.Cause != nil && e.Reason != "" {
		return fmt.Sprintf("intelligence: advisory unavailable (%s): %v", e.Reason, e.Cause)
	}
	if e.Reason != "" {
		return fmt.Sprintf("intelligence: advisory unavailable (%s)", e.Reason)
	}
	if e.Cause != nil {
		return fmt.Sprintf("intelligence: advisory unavailable: %v", e.Cause)
	}
	return ErrUnavailable.Error()
}

func (e *Error) Unwrap() error {
	if e != nil && e.Cause != nil {
		return errors.Join(ErrUnavailable, e.Cause)
	}
	return ErrUnavailable
}

// Reason returns the reason carried by err when it is a fallback error.
func Reason(err error) string {
	var fe *Error
	if errors.As(err, &fe) && fe != nil {
		return fe.Reason
	}
	if errors.Is(err, ErrUnavailable) {
		return "unavailable"
	}
	return ""
}

// NewError builds a typed unavailable error.
func NewError(reason string, cause error) error {
	return &Error{Reason: reason, Cause: cause}
}

// Unavailable is shorthand for NewError.
func Unavailable(reason string, cause error) error {
	return NewError(reason, cause)
}

// State is the breaker state.
type State string

const (
	Closed   State = "closed"
	Open     State = "open"
	HalfOpen State = "half_open"
)

// Config configures the dedicated advisory breaker.
type Config struct {
	FailureThreshold int
	Cooldown         time.Duration
	HalfOpenMax      int
}

// Option customizes breaker construction.
type Option func(*options)

type options struct {
	now func() time.Time
}

// WithClock injects a clock for deterministic tests.
func WithClock(now func() time.Time) Option {
	return func(o *options) {
		if now != nil {
			o.now = now
		}
	}
}

const (
	defaultFailureThreshold = 3
	defaultCooldown         = 30 * time.Second
	defaultHalfOpenMax      = 1
)

// Breaker is a dedicated circuit breaker for the Python intelligence service.
// It is independent from the provider breakers in the Go governance pipeline.
type Breaker struct {
	mu       sync.Mutex
	cfg      Config
	state    State
	failures int
	openedAt time.Time
	probes   int
	now      func() time.Time
}

// NewBreaker builds an advisory breaker with defaults applied.
func NewBreaker(cfg Config, opts ...Option) (*Breaker, error) {
	options := options{now: time.Now}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if options.now == nil {
		return nil, fmt.Errorf("fallback: clock must not be nil")
	}
	if cfg.FailureThreshold < 0 || cfg.Cooldown < 0 || cfg.HalfOpenMax < 0 {
		return nil, fmt.Errorf("fallback: breaker config values must be non-negative")
	}
	if cfg.FailureThreshold == 0 {
		cfg.FailureThreshold = defaultFailureThreshold
	}
	if cfg.Cooldown == 0 {
		cfg.Cooldown = defaultCooldown
	}
	if cfg.HalfOpenMax == 0 {
		cfg.HalfOpenMax = defaultHalfOpenMax
	}
	return &Breaker{cfg: cfg, state: Closed, now: options.now}, nil
}

func (b *Breaker) refreshLocked() {
	if b.state == Open && !b.now().Before(b.openedAt.Add(b.cfg.Cooldown)) {
		b.state = HalfOpen
		b.probes = 0
	}
}

// Allow reports whether a call may be attempted. In half-open state it
// reserves a probe slot.
func (b *Breaker) Allow() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refreshLocked()
	switch b.state {
	case Open:
		return false
	case HalfOpen:
		if b.probes >= b.cfg.HalfOpenMax {
			return false
		}
		b.probes++
		return true
	default:
		return true
	}
}

// Record updates breaker state with the outcome of an attempted call.
func (b *Breaker) Record(success bool) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refreshLocked()
	switch b.state {
	case Open:
		return
	case HalfOpen:
		if b.probes > 0 {
			b.probes--
		}
		if !success {
			b.state = Open
			b.openedAt = b.now()
			b.probes = 0
			return
		}
		b.state = Closed
		b.failures = 0
		b.probes = 0
	case Closed:
		if success {
			b.failures = 0
			return
		}
		b.failures++
		if b.failures >= b.cfg.FailureThreshold {
			b.state = Open
			b.openedAt = b.now()
			b.failures = 0
		}
	}
}

// State returns the current state after applying cooldown transitions.
func (b *Breaker) State() State {
	if b == nil {
		return Closed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refreshLocked()
	return b.state
}
