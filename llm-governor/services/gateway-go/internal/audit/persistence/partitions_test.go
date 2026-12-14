package persistence_test

import (
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
)

func TestPartitionHelpers(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	start := persistence.MonthStart(now)
	if start != time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("MonthStart = %s", start)
	}
	if name := persistence.PartitionName(now); name != "execution_events_2026_12" {
		t.Fatalf("PartitionName = %q", name)
	}
	next := persistence.NextMonthStart(now)
	if next != time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("NextMonthStart = %s", next)
	}
	// August 2026 ends 2026-09-01; 90 days before 2026-12-14 is 2026-09-15.
	if !persistence.IsFullyExpired(time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), now, 90) {
		t.Fatal("August partition should be fully expired")
	}
	if persistence.IsFullyExpired(time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), now, 90) {
		t.Fatal("September partition is not fully expired")
	}
	if persistence.IsFullyExpired(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), now, 90) {
		t.Fatal("current partition must be retained")
	}
}
