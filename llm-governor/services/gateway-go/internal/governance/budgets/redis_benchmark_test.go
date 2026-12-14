package budgets

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/testredis"
)

func cpuModel() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "model name") {
			if _, value, ok := strings.Cut(line, ":"); ok {
				return strings.TrimSpace(value)
			}
		}
	}
	return "unknown"
}

func TestPhase6EnforcementReport(t *testing.T) {
	if os.Getenv("WRITE_PHASE6_ENFORCEMENT_BENCH") != "1" {
		t.Skip("set WRITE_PHASE6_ENFORCEMENT_BENCH=1 to regenerate benchmarks/caching/phase6-enforcement.txt")
	}
	srv, err := testredis.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	prefix := fmt.Sprintf("bench:phase6:enforcement:%d:", time.Now().UnixNano())
	store, err := NewRedisBudgetStore(map[string]Limits{
		"t1": {DailyMicros: 1_000_000_000_000, MonthlyMicros: 1_000_000_000_000, PerRequestMicros: 100_000},
	}, RedisBudgetOptions{
		Addr:            srv.Addr,
		KeyPrefix:       prefix,
		OpTimeout:       200 * time.Millisecond,
		ReservationTTL:  30 * time.Second,
		SweeperInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const (
		warmup     = 50
		iterations = 1000
	)
	reserveDurations := make([]time.Duration, iterations)
	settleDurations := make([]time.Duration, iterations)
	pairDurations := make([]time.Duration, iterations)
	runPair := func(i int, record bool) {
		start := time.Now()
		id, err := store.Reserve("t1", 1000)
		if err != nil {
			t.Fatal(err)
		}
		mid := time.Now()
		if err := store.Settle(id, 1000); err != nil {
			t.Fatal(err)
		}
		end := time.Now()
		if record {
			reserveDurations[i] = mid.Sub(start)
			settleDurations[i] = end.Sub(mid)
			pairDurations[i] = end.Sub(start)
		}
	}
	for i := 0; i < warmup; i++ {
		runPair(i, false)
	}
	runtime.GC()
	for i := 0; i < iterations; i++ {
		runPair(i, true)
	}
	sort.Slice(reserveDurations, func(i, j int) bool { return reserveDurations[i] < reserveDurations[j] })
	sort.Slice(settleDurations, func(i, j int) bool { return settleDurations[i] < settleDurations[j] })
	sort.Slice(pairDurations, func(i, j int) bool { return pairDurations[i] < pairDurations[j] })
	p50 := pairDurations[iterations*50/100]
	p99 := pairDurations[iterations*99/100]
	reserveP50 := reserveDurations[iterations*50/100]
	reserveP99 := reserveDurations[iterations*99/100]
	settleP50 := settleDurations[iterations*50/100]
	settleP99 := settleDurations[iterations*99/100]
	var b strings.Builder
	b.WriteString("Phase 6 enforcement benchmark\n")
	b.WriteString("host_cpu: " + cpuModel() + "\n")
	b.WriteString("backend: redis 7.4.2-alpine (real Lua EVAL, single round trip per operation)\n")
	b.WriteString("workload: Reserve(1000 micros) + Settle(1000 micros), tenant=t1\n")
	b.WriteString(fmt.Sprintf("iterations: warmup=%d measured=%d\n", warmup, iterations))
	b.WriteString(fmt.Sprintf(
		"config=redis_reserve_settle p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f iterations=%d\n",
		p50.Nanoseconds(), p99.Nanoseconds(), float64(p50.Nanoseconds())/1000, float64(p99.Nanoseconds())/1000, iterations,
	))
	b.WriteString(fmt.Sprintf(
		"config=redis_reserve p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f\n",
		reserveP50.Nanoseconds(), reserveP99.Nanoseconds(), float64(reserveP50.Nanoseconds())/1000, float64(reserveP99.Nanoseconds())/1000,
	))
	b.WriteString(fmt.Sprintf(
		"config=redis_settle p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f\n",
		settleP50.Nanoseconds(), settleP99.Nanoseconds(), float64(settleP50.Nanoseconds())/1000, float64(settleP99.Nanoseconds())/1000,
	))
	outPath := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "caching", "phase6-enforcement.txt")
	if err := os.WriteFile(outPath, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
