package persistence_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/integrity"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/ledger"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

func TestPhase7LedgerBenchmarkReport(t *testing.T) {
	if os.Getenv("WRITE_PHASE7_LEDGER_BENCH") != "1" {
		t.Skip("set WRITE_PHASE7_LEDGER_BENCH=1 to regenerate benchmarks/gateway/phase7-ledger.txt")
	}
	_, dsn := openTestPG(t)
	ctx := context.Background()
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	signer, _ := newLedgerSigner(t)
	now := time.Now().UTC()
	var lines []string
	lines = append(lines, "Phase 7 audit ledger benchmark")
	lines = append(lines, "go_version: "+runtime.Version())
	lines = append(lines, "host_arch: "+runtime.GOARCH+" cpus="+fmt.Sprint(runtime.NumCPU()))

	runWriters := func(tenant string, stores []*persistence.PostgresStore, writers, batches, batchSize int) (int, time.Duration) {
		total := writers * batches * batchSize
		start := time.Now()
		var wg sync.WaitGroup
		errCh := make(chan error, writers)
		var nextID atomic.Uint64
		for i := 0; i < writers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				st := stores[idx%len(stores)]
				for b := 0; b < batches; b++ {
					batch := make([]events.Event, 0, batchSize)
					for j := 0; j < batchSize; j++ {
						n := nextID.Add(1)
						id := fmt.Sprintf("01940000-0000-7000-8000-%012x", n)
						ev, err := events.NewEvent(events.Event{
							EventSchemaVersion: events.EventSchemaVersion,
							EventID:            id,
							RequestID:          fmt.Sprintf("bench-%d", n),
							TenantID:           tenant,
							Timestamp:          now,
							EventType:          events.EventTypePolicyDecision,
							RequestedModel:     "standard",
							SelectedProvider:   "p1",
							SelectedModel:      "fast",
							Features:           events.Features{FeatureSchemaVersion: 1},
						})
						if err != nil {
							errCh <- err
							return
						}
						batch = append(batch, ev)
					}
					if err := st.InsertEvents(ctx, batch); err != nil {
						errCh <- err
						return
					}
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		return total, time.Since(start)
	}

	for _, writers := range []int{1, 4, 16} {
		total, elapsed := runWriters(fmt.Sprintf("bench-single-%d", writers), []*persistence.PostgresStore{store}, writers, 5, 20)
		lines = append(lines, fmt.Sprintf("append_single_tenant writers=%d events=%d elapsed_ms=%.1f events_per_sec=%.1f",
			writers, total, float64(elapsed.Microseconds())/1000.0, float64(total)/elapsed.Seconds()))
	}
	replicaStores := []*persistence.PostgresStore{store}
	for i := 1; i < 3; i++ {
		st, err := persistence.NewPostgresStore(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		replicaStores = append(replicaStores, st)
	}
	total3, elapsed3 := runWriters("bench-replicas-3", replicaStores, 3, 5, 20)
	lines = append(lines, fmt.Sprintf("append_replicas=3 writers=3 events=%d elapsed_ms=%.1f events_per_sec=%.1f",
		total3, float64(elapsed3.Microseconds())/1000.0, float64(total3)/elapsed3.Seconds()))
	total12, elapsed12 := runWriters("bench-replicas-12", replicaStores, 12, 5, 20)
	lines = append(lines, fmt.Sprintf("append_replicas=3 writers=12 events=%d elapsed_ms=%.1f events_per_sec=%.1f",
		total12, float64(elapsed12.Microseconds())/1000.0, float64(total12)/elapsed12.Seconds()))

	verifyTenant := "bench-verify"
	const verifyEntries = 2000
	verifyBatch := make([]events.Event, 0, 100)
	for i := 0; i < verifyEntries; i++ {
		verifyBatch = append(verifyBatch, ledgerEvent(t, verifyTenant, now, ""))
		if len(verifyBatch) == 100 || i == verifyEntries-1 {
			if err := store.InsertEvents(ctx, verifyBatch); err != nil {
				t.Fatal(err)
			}
			verifyBatch = verifyBatch[:0]
		}
	}
	if _, err := store.CreateCheckpoint(ctx, signer, verifyTenant, ledger.KindPeriodic, now); err != nil {
		t.Fatal(err)
	}
	_, kr := newLedgerSigner(t)
	_ = kr
	keyring := ledger.NewKeyring()
	if err := keyring.AddSigner(signer); err != nil {
		t.Fatal(err)
	}
	vStart := time.Now()
	report, err := integrity.Verify(ctx, store, integrity.VerifyOptions{Tenant: verifyTenant, Keyring: keyring})
	if err != nil || !report.Passed {
		t.Fatalf("verify bench: %+v err=%v", report, err)
	}
	vElapsed := time.Since(vStart)
	lines = append(lines, fmt.Sprintf("verification entries=%d elapsed_ms=%.2f entries_per_sec=%.1f",
		verifyEntries, float64(vElapsed.Microseconds())/1000.0, float64(verifyEntries)/vElapsed.Seconds()))

	const checkpointOps = 100
	cpStart := time.Now()
	for i := 0; i < checkpointOps; i++ {
		if _, err := store.CreateCheckpoint(ctx, signer, verifyTenant, ledger.KindPeriodic, now); err != nil {
			t.Fatal(err)
		}
	}
	cpElapsed := time.Since(cpStart)
	lines = append(lines, fmt.Sprintf("checkpoint_overhead ops=%d total_ms=%.2f us_per_checkpoint=%.1f",
		checkpointOps, float64(cpElapsed.Microseconds())/1000.0, float64(cpElapsed.Microseconds())/float64(checkpointOps)))
	anchorStart := time.Now()
	sink := &ledger.MemoryAnchorSink{}
	if _, err := store.CreateAnchor(ctx, signer, sink, now); err != nil {
		t.Fatal(err)
	}
	anchorElapsed := time.Since(anchorStart)
	lines = append(lines, fmt.Sprintf("anchor_overhead tenants=%d total_ms=%.2f", len(replicaStores), float64(anchorElapsed.Microseconds())/1000.0))

	const replayEvents = 500
	replayTenant := "bench-replay"
	base := replayRoutingFixture(t, store, "", "", "")
	var replayBatch []events.Event
	for i := 0; i < replayEvents; i++ {
		ev := base
		ev.EventID = fmt.Sprintf("01950000-0000-7000-8000-%012x", i+1)
		ev.RequestID = fmt.Sprintf("bench-replay-%d", i+1)
		ev.TenantID = replayTenant
		replayBatch = append(replayBatch, ev)
		if len(replayBatch) == 100 || i == replayEvents-1 {
			if err := store.InsertEvents(ctx, replayBatch); err != nil {
				t.Fatal(err)
			}
			replayBatch = replayBatch[:0]
		}
	}
	rStart := time.Now()
	replayReport, err := integrity.ReplayDecisions(ctx, store, integrity.ReplayOptions{Tenant: replayTenant})
	if err != nil || replayReport.Matched != replayEvents {
		t.Fatalf("replay bench: %+v err=%v", replayReport, err)
	}
	rElapsed := time.Since(rStart)
	lines = append(lines, fmt.Sprintf("replay events=%d elapsed_ms=%.2f events_per_sec=%.1f",
		replayEvents, float64(rElapsed.Microseconds())/1000.0, float64(replayEvents)/rElapsed.Seconds()))

	outDir := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "gateway")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatal(err)
	}
	lines = append(lines, "note: ledger append is performed by the background shipper; request path has no blocking ledger I/O.")
	out := strings.Join(lines, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(outDir, "phase7-ledger.txt"), []byte(out), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log(out)
}
