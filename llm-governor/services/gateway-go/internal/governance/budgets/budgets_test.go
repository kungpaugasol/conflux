package budgets

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"
)

func mustStore(t *testing.T, limits map[string]Limits, opts ...Option) *MemoryStore {
	t.Helper()
	store, err := NewMemoryStore(limits, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestReserveSettleRelease(t *testing.T) {
	store := mustStore(t, map[string]Limits{
		"t1": {DailyMicros: 10_000, MonthlyMicros: 50_000, PerRequestMicros: 5_000},
	})
	id, err := store.Reserve("t1", 4_000)
	if err != nil {
		t.Fatal(err)
	}
	count, amount := store.Outstanding("t1")
	if count != 1 || amount != 4_000 {
		t.Fatalf("outstanding = %d/%d", count, amount)
	}
	snap, err := store.Snapshot("t1")
	if err != nil {
		t.Fatal(err)
	}
	if snap.DailyReserved != 4_000 || snap.MonthlyReserved != 4_000 || snap.DailySpent != 0 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if err := store.Settle(id, 1_500); err != nil {
		t.Fatal(err)
	}
	if count, amount := store.Outstanding("t1"); count != 0 || amount != 0 {
		t.Fatalf("leaked reservation: %d/%d", count, amount)
	}
	snap, _ = store.Snapshot("t1")
	if snap.DailySpent != 1_500 || snap.DailyReserved != 0 || snap.MonthlySpent != 1_500 {
		t.Fatalf("unexpected snapshot after settle: %+v", snap)
	}
	// Release after settle is a no-op and must not alter spend.
	if err := store.Release(id); err != nil {
		t.Fatal(err)
	}
	if err := store.Settle(id, 100); !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("expected not found on double settle, got %v", err)
	}

	id2, err := store.Reserve("t1", 2_000)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Release(id2); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(id2); err != nil {
		t.Fatalf("release must be idempotent: %v", err)
	}
	snap, _ = store.Snapshot("t1")
	if snap.DailySpent != 1_500 || snap.DailyReserved != 0 {
		t.Fatalf("release changed spend or reserved: %+v", snap)
	}
}

func TestLimitsAndErrors(t *testing.T) {
	store := mustStore(t, map[string]Limits{
		"t1": {DailyMicros: 5_000, MonthlyMicros: 8_000, PerRequestMicros: 3_000},
	})
	// Per-request cap.
	_, err := store.Reserve("t1", 3_001)
	var exceeded *ExceededError
	if !errors.As(err, &exceeded) || exceeded.Scope != "per_request" {
		t.Fatalf("expected per_request exceeded, got %v", err)
	}
	if exceeded.HTTPStatus() != http.StatusPaymentRequired || exceeded.Code() != "budget_exceeded" {
		t.Fatalf("unexpected error mapping: status=%d code=%s", exceeded.HTTPStatus(), exceeded.Code())
	}
	// Daily limit considers reservations.
	id1, err := store.Reserve("t1", 2_000)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := store.Reserve("t1", 2_000)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Reserve("t1", 2_000)
	if !errors.As(err, &exceeded) || exceeded.Scope != "daily" {
		t.Fatalf("expected daily exceeded, got %v", err)
	}
	// Settle smaller frees headroom.
	if err := store.Settle(id1, 500); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reserve("t1", 1_500); err != nil {
		t.Fatalf("expected headroom after settle: %v", err)
	}
	// Unknown tenant fails closed.
	if _, err := store.Reserve("missing", 1); !errors.Is(err, ErrTenantNotConfigured) {
		t.Fatalf("expected tenant not configured, got %v", err)
	}
	if _, err := store.Reserve("t1", -1); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected invalid amount, got %v", err)
	}
	if err := store.Settle(id2, -1); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected invalid amount, got %v", err)
	}
	if err := store.Release("unknown"); err != nil {
		t.Fatalf("unknown release should be no-op: %v", err)
	}
}

func TestConcurrentReservationsNeverExceedLimit(t *testing.T) {
	const (
		limit      = int64(100_000)
		amount     = int64(1_000)
		goroutines = 1000
		successes  = 100
	)
	store := mustStore(t, map[string]Limits{
		"t1": {DailyMicros: limit, MonthlyMicros: limit, PerRequestMicros: amount},
	})
	var wg sync.WaitGroup
	var okCount int64
	var mu sync.Mutex
	var reservedTotal int64
	var failCount int64
	ids := make(chan ReservationID, goroutines)
	start := make(chan struct{})
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			<-start
			id, err := store.Reserve("t1", amount)
			if err == nil {
				mu.Lock()
				okCount++
				reservedTotal += amount
				mu.Unlock()
				ids <- id
				return
			}
			var exceeded *ExceededError
			if errors.As(err, &exceeded) {
				mu.Lock()
				failCount++
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()
	close(ids)

	if okCount != successes {
		t.Fatalf("successful reservations = %d, want %d", okCount, successes)
	}
	if failCount != goroutines-successes {
		t.Fatalf("budget failures = %d, want %d", failCount, goroutines-successes)
	}
	if reservedTotal > limit {
		t.Fatalf("reserved total %d exceeds limit %d", reservedTotal, limit)
	}
	count, amountHeld := store.Outstanding("t1")
	if count != successes || amountHeld != reservedTotal || amountHeld > limit {
		t.Fatalf("outstanding = %d/%d", count, amountHeld)
	}
	snap, _ := store.Snapshot("t1")
	if snap.DailyReserved > limit || snap.MonthlyReserved > limit {
		t.Fatalf("snapshot exceeds limit: %+v", snap)
	}
	// Release everything and verify no reservation leaked.
	for id := range ids {
		if err := store.Release(id); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
	if count, amount := store.Outstanding("t1"); count != 0 || amount != 0 {
		t.Fatalf("leak after release: count=%d amount=%d", count, amount)
	}
	// Limit is fully available again.
	id, err := store.Reserve("t1", amount)
	if err != nil {
		t.Fatalf("expected reservation after releases: %v", err)
	}
	if err := store.Release(id); err != nil {
		t.Fatal(err)
	}
}

func TestReservationFreedOnErrorCancelPanic(t *testing.T) {
	store := mustStore(t, map[string]Limits{
		"t1": {DailyMicros: 10_000, MonthlyMicros: 10_000, PerRequestMicros: 5_000},
	})

	releaseOnPreExecFailure := func(name string, preExec func() error) {
		t.Run(name, func(t *testing.T) {
			id, err := store.Reserve("t1", 1_000)
			if err != nil {
				t.Fatal(err)
			}
			settled := false
			defer func() {
				if !settled {
					_ = store.Release(id)
				}
			}()
			if err := preExec(); err != nil {
				return
			}
			if err := store.Settle(id, 1_000); err != nil {
				t.Fatal(err)
			}
			settled = true
			if count, amount := store.Outstanding("t1"); count != 0 || amount != 0 {
				t.Fatalf("leaked reservation: %d/%d", count, amount)
			}
		})
	}

	releaseOnPreExecFailure("pre-exec error releases", func() error {
		return errors.New("injected failure")
	})
	releaseOnPreExecFailure("cancellation releases", func() error {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx.Err()
	})
	if count, amount := store.Outstanding("t1"); count != 0 || amount != 0 {
		t.Fatalf("leaked reservation after error/cancel: %d/%d", count, amount)
	}
	snap, _ := store.Snapshot("t1")
	if snap.DailySpent != 0 || snap.DailyReserved != 0 || snap.MonthlySpent != 0 {
		t.Fatalf("pre-exec failures changed spend: %+v", snap)
	}

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic")
			}
		}()
		id, err := store.Reserve("t1", 1_000)
		if err != nil {
			t.Fatal(err)
		}
		settled := false
		defer func() {
			if !settled {
				_ = store.Release(id)
			}
		}()
		panic("provider panic")
	}()
	if count, amount := store.Outstanding("t1"); count != 0 || amount != 0 {
		t.Fatalf("leaked reservation after panic: %d/%d", count, amount)
	}
	snap, _ = store.Snapshot("t1")
	if snap.DailySpent != 0 || snap.DailyReserved != 0 {
		t.Fatalf("panic changed spend: %+v", snap)
	}

	id, err := store.Reserve("t1", 1_000)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Settle(id, 400); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.Snapshot("t1")
	if snap.DailySpent != 400 || snap.DailyReserved != 0 || snap.OutstandingCount != 0 {
		t.Fatalf("partial settle accounting wrong: %+v", snap)
	}
}

func TestCancelInFlightReleases(t *testing.T) {
	store := mustStore(t, map[string]Limits{
		"t1": {DailyMicros: 10_000, MonthlyMicros: 10_000, PerRequestMicros: 10_000},
	})
	func() {
		id, err := store.Reserve("t1", 4_000)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Release(id)
		// Simulate client cancellation before executing provider.
	}()
	if count, amount := store.Outstanding("t1"); count != 0 || amount != 0 {
		t.Fatalf("leaked reservation on cancel: %d/%d", count, amount)
	}
	snap, _ := store.Snapshot("t1")
	if snap.DailySpent != 0 || snap.DailyReserved != 0 {
		t.Fatalf("cancel changed spend: %+v", snap)
	}
}

func TestWindowRollover(t *testing.T) {
	now := time.Date(2026, 1, 30, 23, 0, 0, 0, time.UTC)
	store := mustStore(t, map[string]Limits{
		"t1": {DailyMicros: 5_000, MonthlyMicros: 8_000, PerRequestMicros: 5_000},
	}, WithClock(func() time.Time { return now }))
	id, err := store.Reserve("t1", 4_000)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Settle(id, 4_000); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reserve("t1", 2_000); err == nil {
		t.Fatal("expected daily limit")
	}
	// Next day but same month resets daily limit; monthly still consumed.
	now = time.Date(2026, 1, 31, 0, 1, 0, 0, time.UTC)
	id, err = store.Reserve("t1", 2_000)
	if err != nil {
		t.Fatalf("expected new day headroom: %v", err)
	}
	if err := store.Settle(id, 2_000); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reserve("t1", 3_000); err == nil {
		t.Fatal("expected monthly limit exceeded (4000+2000 spent, 3000 requested)")
	}
	snap, _ := store.Snapshot("t1")
	if snap.DailySpent != 2_000 || snap.MonthlySpent != 6_000 {
		t.Fatalf("unexpected rollover snapshot: %+v", snap)
	}
}

func TestNewMemoryStoreValidation(t *testing.T) {
	if _, err := NewMemoryStore(map[string]Limits{"": {}}); err == nil {
		t.Fatal("expected empty tenant error")
	}
	if _, err := NewMemoryStore(map[string]Limits{"t": {DailyMicros: -1}}); err == nil {
		t.Fatal("expected negative limit error")
	}
}

func ExampleMemoryStore() {
	store, _ := NewMemoryStore(map[string]Limits{
		"t1": {DailyMicros: 10_000, MonthlyMicros: 100_000, PerRequestMicros: 5_000},
	})
	id, _ := store.Reserve("t1", 2_000)
	_ = store.Settle(id, 1_200)
	snap, _ := store.Snapshot("t1")
	fmt.Printf("%d %d\n", snap.DailySpent, snap.OutstandingCount)
	// Output: 1200 0
}
