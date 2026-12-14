package fallback

import (
	"errors"
	"net"
	"testing"
	"time"
)

func TestBreakerLifecycle(t *testing.T) {
	now := time.Unix(1000, 0)
	b, err := NewBreaker(Config{FailureThreshold: 2, Cooldown: time.Second, HalfOpenMax: 1}, WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	if !b.Allow() || b.State() != Closed {
		t.Fatal("closed breaker rejected call")
	}
	b.Record(false)
	if b.State() != Closed || !b.Allow() {
		t.Fatal("breaker opened before threshold")
	}
	b.Record(false)
	if b.State() != Open || b.Allow() {
		t.Fatal("breaker did not open at threshold")
	}
	now = now.Add(time.Second)
	if b.State() != HalfOpen {
		t.Fatalf("state = %s, want half_open", b.State())
	}
	if !b.Allow() {
		t.Fatal("half-open probe rejected")
	}
	if b.Allow() {
		t.Fatal("extra half-open probe allowed")
	}
	b.Record(false)
	if b.State() != Open {
		t.Fatal("failed probe did not reopen breaker")
	}
	now = now.Add(time.Second)
	if !b.Allow() {
		t.Fatal("half-open probe rejected after cooldown")
	}
	b.Record(true)
	if b.State() != Closed {
		t.Fatal("successful probe did not close breaker")
	}
}

func TestUnavailableError(t *testing.T) {
	err := Unavailable("timeout", net.ErrClosed)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatal("error does not match ErrUnavailable")
	}
	if Reason(err) != "timeout" {
		t.Fatalf("reason = %q", Reason(err))
	}
	var fe *Error
	if !errors.As(err, &fe) || fe.Cause != net.ErrClosed {
		t.Fatal("cause not preserved")
	}
	if Reason(nil) != "" || Reason(errors.New("other")) != "" {
		t.Fatal("unexpected reason for non-fallback error")
	}
}
