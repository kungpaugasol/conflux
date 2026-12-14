package enforcement

import (
	"context"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func newTestBreaker(t *testing.T, cfg BreakerConfig) (*MemoryBreaker, *fakeClock) {
	t.Helper()
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	breaker, err := NewMemoryBreaker(cfg, WithBreakerClock(clock.Now))
	if err != nil {
		t.Fatal(err)
	}
	return breaker, clock
}

func upstream5xx() error {
	return &interfaces.ProviderError{Kind: interfaces.ErrorUpstream5xx, Status: 500, Message: "upstream 500"}
}

func upstream4xx() error {
	return &interfaces.ProviderError{Kind: interfaces.ErrorUpstream4xx, Status: 400, Message: "upstream 400"}
}

func TestBreakerOpenClosedTransitions(t *testing.T) {
	breaker, clock := newTestBreaker(t, BreakerConfig{
		ConsecutiveFailures: 3,
		Cooldown:            time.Second,
		MinRequests:         100,
	})
	p, m := "p", "m"
	if breaker.State(p, m) != BreakerClosed || !breaker.Available(p, m) {
		t.Fatal("new breaker should be closed")
	}
	breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
	breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
	if breaker.State(p, m) != BreakerClosed {
		t.Fatal("should remain closed after 2 failures")
	}
	breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
	if breaker.State(p, m) != BreakerOpen {
		t.Fatalf("state = %s, want open", breaker.State(p, m))
	}
	if breaker.Available(p, m) || breaker.Allow(p, m) {
		t.Fatal("open breaker must not allow traffic")
	}
	clock.Advance(time.Second)
	if breaker.State(p, m) != BreakerHalfOpen {
		t.Fatalf("state = %s, want half_open after cooldown", breaker.State(p, m))
	}
	if !breaker.Allow(p, m) {
		t.Fatal("half-open should allow probe")
	}
	if breaker.Allow(p, m) {
		t.Fatal("half-open second probe should be rejected while first in flight")
	}
	breaker.Record(p, m, BreakerOutcome{Err: nil})
	if breaker.State(p, m) != BreakerClosed {
		t.Fatalf("state = %s, want closed after successful probe", breaker.State(p, m))
	}
	if !breaker.Allow(p, m) {
		t.Fatal("closed breaker should allow")
	}
}

func TestBreakerHalfOpenFailureReopens(t *testing.T) {
	breaker, clock := newTestBreaker(t, BreakerConfig{
		ConsecutiveFailures: 2,
		Cooldown:            time.Second,
		HalfOpenMaxProbes:   2,
		MinRequests:         100,
	})
	p, m := "p", "m"
	breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
	breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
	clock.Advance(time.Second)
	if breaker.State(p, m) != BreakerHalfOpen {
		t.Fatal("expected half-open")
	}
	if !breaker.Allow(p, m) || !breaker.Allow(p, m) {
		t.Fatal("expected two probes")
	}
	if breaker.Allow(p, m) {
		t.Fatal("expected probe limit")
	}
	breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
	if breaker.State(p, m) != BreakerOpen {
		t.Fatalf("state = %s, want reopen after failed probe", breaker.State(p, m))
	}
	clock.Advance(time.Second)
	if breaker.State(p, m) != BreakerHalfOpen || !breaker.Allow(p, m) {
		t.Fatal("expected half-open again after second cooldown")
	}
}

func TestBreakerIgnores4xxAndClientCancels(t *testing.T) {
	breaker, _ := newTestBreaker(t, BreakerConfig{
		ConsecutiveFailures:  1,
		MinRequests:          1,
		FailureRateThreshold: 1.0,
	})
	p, m := "p", "m"
	for i := 0; i < 10; i++ {
		breaker.Record(p, m, BreakerOutcome{Err: upstream4xx()})
		breaker.Record(p, m, BreakerOutcome{Err: &interfaces.ProviderError{Kind: interfaces.ErrorCanceled}})
		breaker.Record(p, m, BreakerOutcome{Err: context.Canceled})
		breaker.Record(p, m, BreakerOutcome{Err: upstream5xx(), ClientClosed: true})
	}
	if breaker.State(p, m) != BreakerClosed {
		t.Fatalf("non-countable outcomes opened breaker: %s", breaker.State(p, m))
	}
	// Countable kinds: 5xx, timeout, network, 429.
	for _, err := range []error{
		&interfaces.ProviderError{Kind: interfaces.ErrorTimeout},
		&interfaces.ProviderError{Kind: interfaces.ErrorNetwork},
		&interfaces.ProviderError{Kind: interfaces.ErrorRateLimited, Status: 429},
	} {
		if !IsCountableFailure(err) {
			t.Fatalf("%v should be countable", err)
		}
	}
	if IsCountableFailure(upstream4xx()) || IsCountableFailure(context.Canceled) {
		t.Fatal("4xx and cancel must not be countable")
	}
}

func TestBreakerRollingFailureRate(t *testing.T) {
	breaker, clock := newTestBreaker(t, BreakerConfig{
		FailureRateThreshold: 0.5,
		MinRequests:          4,
		ConsecutiveFailures:  100,
		RollingWindow:        10 * time.Second,
	})
	p, m := "p", "m"
	breaker.Record(p, m, BreakerOutcome{Err: nil})
	breaker.Record(p, m, BreakerOutcome{Err: nil})
	breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
	if breaker.State(p, m) != BreakerClosed {
		t.Fatal("should stay closed with 1/3 failures")
	}
	breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
	if breaker.State(p, m) != BreakerOpen {
		t.Fatalf("state = %s, want open at 2/4 failures", breaker.State(p, m))
	}
	// Old events age out of rolling window; a different model is unaffected.
	other, _ := newTestBreaker(t, BreakerConfig{RollingWindow: 10 * time.Second, MinRequests: 2})
	other.Record("p", "other", BreakerOutcome{Err: upstream5xx()})
	clock.Advance(time.Hour)
	if other.State("p", "other") != BreakerClosed {
		t.Fatal("isolated model unexpectedly tripped")
	}
}

func TestBreakerPerProviderModelIsolation(t *testing.T) {
	breaker, _ := newTestBreaker(t, BreakerConfig{ConsecutiveFailures: 1, MinRequests: 100})
	breaker.Record("p1", "m", BreakerOutcome{Err: upstream5xx()})
	if breaker.State("p1", "m") != BreakerOpen {
		t.Fatal("p1/m should be open")
	}
	if breaker.State("p2", "m") != BreakerClosed || breaker.State("p1", "m2") != BreakerClosed {
		t.Fatal("breaker state leaked across provider/model keys")
	}
}

func TestBreakerConcurrent(t *testing.T) {
	breaker, _ := newTestBreaker(t, BreakerConfig{ConsecutiveFailures: 50, MinRequests: 100})
	p, m := "p", "m"
	done := make(chan struct{})
	for i := 0; i < 20; i++ {
		go func(i int) {
			defer func() { done <- struct{}{} }()
			for j := 0; j < 50; j++ {
				breaker.Allow(p, m)
				if (i+j)%3 == 0 {
					breaker.Record(p, m, BreakerOutcome{Err: upstream5xx()})
				} else {
					breaker.Record(p, m, BreakerOutcome{})
				}
				_ = breaker.Available(p, m)
				_ = breaker.State(p, m)
			}
		}(i)
	}
	for i := 0; i < 20; i++ {
		<-done
	}
}
