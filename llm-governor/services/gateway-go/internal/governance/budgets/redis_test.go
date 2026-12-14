package budgets

import (
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/testredis"
)

var redisTestPrefixSeq atomic.Uint64

func newRedisBudgetTest(t *testing.T, limits map[string]Limits, opts func(*RedisBudgetOptions)) (*RedisBudgetStore, string, *testredis.Server) {
	t.Helper()
	srv, err := testredis.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	prefix := fmt.Sprintf("test:budgets:%d:%d:", time.Now().UnixNano(), redisTestPrefixSeq.Add(1))
	options := RedisBudgetOptions{
		Addr:            srv.Addr,
		KeyPrefix:       prefix,
		OpTimeout:       100 * time.Millisecond,
		ReservationTTL:  2 * time.Second,
		SweeperInterval: -1,
	}
	if opts != nil {
		opts(&options)
	}
	store, err := NewRedisBudgetStore(limits, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, prefix, srv
}

func newSiblingRedisStore(t *testing.T, srv *testredis.Server, prefix string, limits map[string]Limits, opts func(*RedisBudgetOptions)) *RedisBudgetStore {
	t.Helper()
	options := RedisBudgetOptions{
		Addr:            srv.Addr,
		KeyPrefix:       prefix,
		OpTimeout:       100 * time.Millisecond,
		ReservationTTL:  2 * time.Second,
		SweeperInterval: -1,
	}
	if opts != nil {
		opts(&options)
	}
	store, err := NewRedisBudgetStore(limits, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestRedisBudgetReserveSettleRelease(t *testing.T) {
	limits := map[string]Limits{
		"t1": {DailyMicros: 10_000, MonthlyMicros: 50_000, PerRequestMicros: 5_000},
	}
	store, _, _ := newRedisBudgetTest(t, limits, nil)
	id, err := store.Reserve("t1", 4_000)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := store.Snapshot("t1")
	if err != nil {
		t.Fatal(err)
	}
	if snap.DailyReserved != 4_000 || snap.MonthlyReserved != 4_000 || snap.DailySpent != 0 ||
		snap.OutstandingCount != 1 || snap.OutstandingAmount != 4_000 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if err := store.Settle(id, 1_500); err != nil {
		t.Fatal(err)
	}
	snap, _ = store.Snapshot("t1")
	if snap.DailySpent != 1_500 || snap.MonthlySpent != 1_500 || snap.DailyReserved != 0 || snap.OutstandingCount != 0 {
		t.Fatalf("unexpected snapshot after settle: %+v", snap)
	}
	if err := store.Release(id); err != nil {
		t.Fatal(err)
	}
	if err := store.Settle(id, 100); !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("expected not found on double settle, got %v", err)
	}
	snap, _ = store.Snapshot("t1")
	if snap.DailySpent != 1_500 {
		t.Fatalf("double settle changed spend: %+v", snap)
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

func TestRedisBudgetLimitsAndErrors(t *testing.T) {
	limits := map[string]Limits{
		"t1": {DailyMicros: 5_000, MonthlyMicros: 8_000, PerRequestMicros: 3_000},
	}
	store, _, _ := newRedisBudgetTest(t, limits, nil)
	_, err := store.Reserve("t1", 3_001)
	var exceeded *ExceededError
	if !errors.As(err, &exceeded) || exceeded.Scope != "per_request" {
		t.Fatalf("expected per_request exceeded, got %v", err)
	}
	if exceeded.HTTPStatus() != http.StatusPaymentRequired || exceeded.Code() != "budget_exceeded" {
		t.Fatalf("unexpected mapping: status=%d code=%s", exceeded.HTTPStatus(), exceeded.Code())
	}
	id1, err := store.Reserve("t1", 2_000)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := store.Reserve("t1", 2_000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reserve("t1", 2_000); !errors.As(err, &exceeded) || exceeded.Scope != "daily" {
		t.Fatalf("expected daily exceeded, got %v", err)
	}
	if err := store.Settle(id1, 500); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reserve("t1", 1_500); err != nil {
		t.Fatalf("expected headroom after settle: %v", err)
	}
	if _, err := store.Reserve("missing", 1); !errors.Is(err, ErrTenantNotConfigured) {
		t.Fatalf("expected tenant not configured, got %v", err)
	}
	if _, err := store.Reserve("t1", -1); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected invalid amount, got %v", err)
	}
	if err := store.Settle(id2, -1); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected invalid amount, got %v", err)
	}
	if err := store.Settle("unknown", 1); !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("expected not found, got %v", err)
	}
	if err := store.Release("unknown"); err != nil {
		t.Fatalf("unknown release should be no-op: %v", err)
	}
}

func TestRedisBudgetConcurrentReservationsAcrossThreeGateways(t *testing.T) {
	const (
		limit      = int64(100_000)
		amount     = int64(1_000)
		goroutines = 1000
		successes  = 100
	)
	limits := map[string]Limits{
		"t1": {DailyMicros: limit, MonthlyMicros: limit, PerRequestMicros: amount},
	}
	store1, prefix, srv := newRedisBudgetTest(t, limits, nil)
	stores := []*RedisBudgetStore{
		store1,
		newSiblingRedisStore(t, srv, prefix, limits, nil),
		newSiblingRedisStore(t, srv, prefix, limits, nil),
	}
	var wg sync.WaitGroup
	var okCount atomic.Int64
	var failCount atomic.Int64
	var reservedTotal atomic.Int64
	ids := make(chan ReservationID, goroutines)
	start := make(chan struct{})
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		store := stores[i%len(stores)]
		go func() {
			defer wg.Done()
			<-start
			id, err := store.Reserve("t1", amount)
			if err == nil {
				okCount.Add(1)
				reservedTotal.Add(amount)
				ids <- id
				return
			}
			var exceeded *ExceededError
			if errors.As(err, &exceeded) {
				failCount.Add(1)
				return
			}
			t.Errorf("unexpected reserve error: %v", err)
		}()
	}
	close(start)
	wg.Wait()
	close(ids)

	if okCount.Load() != successes {
		t.Fatalf("successful reservations = %d, want %d", okCount.Load(), successes)
	}
	if failCount.Load() != goroutines-successes {
		t.Fatalf("budget failures = %d, want %d", failCount.Load(), goroutines-successes)
	}
	if reservedTotal.Load() > limit {
		t.Fatalf("reserved total %d exceeds limit %d", reservedTotal.Load(), limit)
	}
	snap, err := store1.Snapshot("t1")
	if err != nil {
		t.Fatal(err)
	}
	if snap.OutstandingCount != successes || snap.OutstandingAmount != limit || snap.DailyReserved != limit {
		t.Fatalf("snapshot = %+v, want count=%d amount=%d", snap, successes, limit)
	}
	for id := range ids {
		if err := store1.Release(id); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
	snap, _ = store1.Snapshot("t1")
	if snap.DailyReserved != 0 || snap.OutstandingCount != 0 || snap.OutstandingAmount != 0 {
		t.Fatalf("leak after release: %+v", snap)
	}
	id, err := store1.Reserve("t1", amount)
	if err != nil {
		t.Fatalf("expected reservation after releases: %v", err)
	}
	if err := store1.Release(id); err != nil {
		t.Fatal(err)
	}
}

func TestRedisBudgetCrashExpiryAndSweeper(t *testing.T) {
	limits := map[string]Limits{
		"t1": {DailyMicros: 10_000, MonthlyMicros: 10_000, PerRequestMicros: 10_000},
	}
	store1, prefix, srv := newRedisBudgetTest(t, limits, func(o *RedisBudgetOptions) {
		o.ReservationTTL = 150 * time.Millisecond
	})
	store2 := newSiblingRedisStore(t, srv, prefix, limits, func(o *RedisBudgetOptions) {
		o.ReservationTTL = 150 * time.Millisecond
	})
	if _, err := store1.Reserve("t1", 10_000); err != nil {
		t.Fatal(err)
	}
	// Crash simulation: reserve with no settle; limit is temporarily exhausted.
	var exceeded *ExceededError
	if _, err := store1.Reserve("t1", 10_000); !errors.As(err, &exceeded) {
		t.Fatalf("expected exhausted limit before ttl, got %v", err)
	}
	time.Sleep(250 * time.Millisecond)
	count1, err := store1.SweepExpired()
	if err != nil {
		t.Fatal(err)
	}
	count2, err := store2.SweepExpired()
	if err != nil {
		t.Fatal(err)
	}
	count3, err := store1.SweepExpired()
	if err != nil {
		t.Fatal(err)
	}
	if count1 != 1 || count2 != 0 || count3 != 0 {
		t.Fatalf("sweep counts = %d/%d/%d, want 1/0/0", count1, count2, count3)
	}
	snap, err := store1.Snapshot("t1")
	if err != nil {
		t.Fatal(err)
	}
	if snap.DailyReserved != 0 || snap.MonthlyReserved != 0 || snap.OutstandingCount != 0 {
		t.Fatalf("expired reservation still held: %+v", snap)
	}
	// Limit is available again after crash expiry.
	id, err := store1.Reserve("t1", 10_000)
	if err != nil {
		t.Fatalf("expected reservation after ttl expiry: %v", err)
	}
	if err := store1.Release(id); err != nil {
		t.Fatal(err)
	}
	// Lazy reconciliation on Reserve also frees expired reservations.
	if _, err := store1.Reserve("t1", 10_000); err != nil {
		t.Fatal(err)
	}
	time.Sleep(250 * time.Millisecond)
	id, err = store1.Reserve("t1", 10_000)
	if err != nil {
		t.Fatalf("expected lazy prune to free expired reservation: %v", err)
	}
	if err := store1.Release(id); err != nil {
		t.Fatal(err)
	}
}

func TestRedisBudgetUnavailableReturnsTypedError(t *testing.T) {
	store, err := NewRedisBudgetStore(map[string]Limits{
		"t1": {DailyMicros: 10_000, MonthlyMicros: 10_000, PerRequestMicros: 10_000},
	}, RedisBudgetOptions{
		Addr:            "127.0.0.1:1",
		KeyPrefix:       "test:down:" + fmt.Sprint(time.Now().UnixNano()) + ":",
		OpTimeout:       30 * time.Millisecond,
		SweeperInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	_, err = store.Reserve("t1", 100)
	var unavailable *UnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("expected UnavailableError, got %v", err)
	}
	if unavailable.HTTPStatus() != http.StatusServiceUnavailable || unavailable.Code() != "budget_unavailable" {
		t.Fatalf("unexpected mapping: status=%d code=%s", unavailable.HTTPStatus(), unavailable.Code())
	}
	if err := store.Settle("res-1", 10); !errors.As(err, &unavailable) {
		t.Fatalf("expected unavailable settle, got %v", err)
	}
	if err := store.Release("res-1"); !errors.As(err, &unavailable) {
		t.Fatalf("expected unavailable release, got %v", err)
	}
}
