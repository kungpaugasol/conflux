package persistence_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

func benchEvent(i int, ts time.Time) events.Event {
	return events.Event{
		EventSchemaVersion: events.EventSchemaVersion,
		EventID:            fmt.Sprintf("01900000-0000-7000-8000-%012x", i),
		EventType:          events.EventTypePolicyDecision,
		TenantID:           "tenant-bench",
		RequestID:          fmt.Sprintf("req-%d", i),
		Timestamp:          ts,
		PolicyDecisions:    []events.PolicyDecisionRecord{{Stage: "route", Allowed: true}},
	}
}

func TestPhase7BenchmarkReport(t *testing.T) {
	if os.Getenv("WRITE_PHASE7_BENCH") != "1" {
		t.Skip("set WRITE_PHASE7_BENCH=1 to regenerate benchmarks/gateway/phase7-events.txt")
	}
	var lines []string
	lines = append(lines, "Phase 7 observability/audit benchmark")
	lines = append(lines, "go_version: "+runtime.Version())
	lines = append(lines, "host_arch: "+runtime.GOARCH+" cpus="+fmt.Sprint(runtime.NumCPU()))

	// 1) Request-path enqueue overhead (validation + non-blocking enqueue).
	enqDir := t.TempDir()
	enqWAL, err := events.OpenWAL(events.WALOptions{Dir: enqDir, MaxBytes: 2 << 30, SegmentBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	enqSink, err := events.NewSink(events.SinkOptions{
		WAL: enqWAL, QueueSize: 1 << 20, FsyncInterval: time.Hour, FailureMode: events.FailureDegrade,
	})
	if err != nil {
		t.Fatal(err)
	}
	enqEvent := benchEvent(0, time.Now().UTC())
	enqEvent.EventID = ""
	enqRes := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			ev := enqEvent
			ev.EventID = ""
			_ = enqSink.Enqueue(ev)
		}
	})
	lines = append(lines, fmt.Sprintf("enqueue_ns_per_op=%.1f enqueue_allocs_per_op=%.1f enqueue_bytes_per_op=%d",
		float64(enqRes.T.Nanoseconds())/float64(enqRes.N),
		float64(enqRes.MemAllocs)/float64(enqRes.N),
		int64(enqRes.MemBytes/uint64(enqRes.N))))
	_ = enqSink.Close()

	// 2) Sustained batch insert throughput to Postgres.
	pool, dsn := openTestPG(t)
	_ = pool
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const pgEvents = 20000
	const batchSize = 500
	now := time.Now().UTC()
	pgStart := time.Now()
	for start := 0; start < pgEvents; start += batchSize {
		batch := make([]events.Event, 0, batchSize)
		for i := start; i < start+batchSize && i < pgEvents; i++ {
			batch = append(batch, benchEvent(i+1, now))
		}
		if err := store.InsertEvents(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
	}
	pgElapsed := time.Since(pgStart)
	lines = append(lines, fmt.Sprintf("postgres_sustained_events=%d batch_size=%d elapsed_ms=%.2f events_per_sec=%.1f",
		pgEvents, batchSize, float64(pgElapsed.Microseconds())/1000.0, float64(pgEvents)/pgElapsed.Seconds()))

	// 3) WAL replay time for 1M events.
	const replayEvents = 1000000
	walDir := t.TempDir()
	wal, err := events.OpenWAL(events.WALOptions{Dir: walDir, MaxBytes: 2 << 30})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := jsonMarshalBench(benchEvent(1, now))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < replayEvents; i++ {
		if _, err := wal.Append(payload); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := wal.Sync(); err != nil {
		t.Fatal(err)
	}
	replayStart := time.Now()
	recs, err := events.ReadWALRecords(walDir, 0)
	replayElapsed := time.Since(replayStart)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != replayEvents {
		t.Fatalf("replayed %d events, want %d", len(recs), replayEvents)
	}
	lines = append(lines, fmt.Sprintf("wal_replay_events=%d replay_ms=%.1f replay_events_per_sec=%.1f wal_bytes=%d",
		replayEvents, float64(replayElapsed.Microseconds())/1000.0, float64(replayEvents)/replayElapsed.Seconds(), wal.Bytes()))
	_ = wal.Close()

	// 4) Drop rate under 2x queue overload (enqueue 2x capacity while writer runs).
	overDir := t.TempDir()
	overWAL, err := events.OpenWAL(events.WALOptions{Dir: overDir, MaxBytes: 1 << 30, SegmentBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	const queueSize = 1024
	overSink, err := events.NewSink(events.SinkOptions{
		WAL: overWAL, QueueSize: queueSize, FsyncInterval: 10 * time.Millisecond, FailureMode: events.FailureDegrade,
	})
	if err != nil {
		t.Fatal(err)
	}
	const offered = queueSize * 2
	dropStart := time.Now()
	for i := 0; i < offered; i++ {
		_ = overSink.Enqueue(benchEvent(i+100000, now))
	}
	dropElapsed := time.Since(dropStart)
	dropped := overSink.TotalDropped()
	lines = append(lines, fmt.Sprintf("overload_queue_size=%d offered=2x=%d elapsed_ms=%.3f dropped=%d drop_rate_pct=%.1f",
		queueSize, offered, float64(dropElapsed.Microseconds())/1000.0, dropped, 100.0*float64(dropped)/float64(offered)))
	_ = overSink.Close()

	outDir := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "gateway")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatal(err)
	}
	lines = append(lines, "request_path_overhead: enqueue cost is the non-blocking queue send plus event validation; WAL append/fsync and Postgres shipping are off the request path.")
	out := strings.Join(lines, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(outDir, "phase7-events.txt"), []byte(out), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log(out)
}

func jsonMarshalBench(v any) ([]byte, error) {
	return jsonMarshal(v)
}
