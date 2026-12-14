package events

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestEnqueueNeverBlocksAndCountsDrop(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	now := time.Now()
	s := &Sink{
		wal:          wal,
		queue:        make(chan queueItem, 1),
		gapQueue:     make(chan Event, 1),
		failureMode:  FailureDegrade,
		warnInterval: 10 * time.Second,
		now:          func() time.Time { return now },
		dropCounts:   make(map[string]int64),
		stop:         make(chan struct{}),
	}
	ev1, _ := NewEvent(testEvent(1))
	if err := s.enqueueNormalized(ev1); err != nil {
		t.Fatal(err)
	}
	ev2, _ := NewEvent(testEvent(2))
	start := time.Now()
	if err := s.enqueueNormalized(ev2); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("enqueue blocked for %s", elapsed)
	}
	if s.Dropped("queue_full") != 1 {
		t.Fatalf("queue_full drops = %d, want 1", s.Dropped("queue_full"))
	}
	if s.TotalDropped() != 1 {
		t.Fatalf("total dropped = %d", s.TotalDropped())
	}
}

func TestFailClosedEnqueueReturnsAuditUnavailableWhenFull(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	s := &Sink{
		wal:          wal,
		queue:        make(chan queueItem, 1),
		gapQueue:     make(chan Event, 1),
		failureMode:  FailureFailClosed,
		warnInterval: 10 * time.Second,
		now:          time.Now,
		dropCounts:   make(map[string]int64),
		stop:         make(chan struct{}),
	}
	ev1, _ := NewEvent(testEvent(1))
	if err := s.enqueueNormalized(ev1); err != nil {
		t.Fatal(err)
	}
	ev2, _ := NewEvent(testEvent(2))
	if err := s.enqueueNormalized(ev2); !errors.Is(err, ErrAuditUnavailable) {
		t.Fatalf("err = %v, want ErrAuditUnavailable", err)
	}
	if err := s.PreflightAudit(); !errors.Is(err, ErrAuditUnavailable) {
		t.Fatalf("preflight err = %v, want ErrAuditUnavailable", err)
	}
	// Telemetry remains droppable even in fail_closed mode.
	telemetry := Event{EventSchemaVersion: 1, EventType: EventTypeCacheOutcome}
	if err := s.enqueueNormalized(telemetry); err != nil {
		t.Fatalf("telemetry drop should not reject: %v", err)
	}
}

func TestDropWarnRateLimitedMaxOnePer10s(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	current := time.Unix(1000, 0)
	s := &Sink{
		wal:          nil,
		failureMode:  FailureDegrade,
		warnInterval: 10 * time.Second,
		logger:       logger,
		now:          func() time.Time { return current },
		dropCounts:   make(map[string]int64),
		stop:         make(chan struct{}),
	}
	for i := 0; i < 100; i++ {
		s.drop(EventTypePolicyDecision, "queue_full")
	}
	lines := strings.Count(buf.String(), "\n")
	if lines != 1 {
		t.Fatalf("warn lines within 10s = %d, want 1: %s", lines, buf.String())
	}
	if !strings.Contains(buf.String(), `"dropped_total":1`) || !strings.Contains(buf.String(), `"window_dropped":1`) {
		t.Fatalf("warn missing drop counts: %s", buf.String())
	}
	current = current.Add(10 * time.Second)
	s.drop(EventTypePolicyDecision, "queue_full")
	if lines := strings.Count(buf.String(), "\n"); lines != 2 {
		t.Fatalf("warn lines after 10s = %d, want 2", lines)
	}
}

func TestSinkSyncAndCloseDurablyAppend(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	sink, err := NewSink(SinkOptions{WAL: wal, QueueSize: 64, FsyncInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		ev, err := NewEvent(testEvent(i))
		if err != nil {
			t.Fatal(err)
		}
		if err := sink.Enqueue(ev); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sink.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	recs, err := ReadWALRecords(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 10 {
		t.Fatalf("durable records = %d, want 10", len(recs))
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSinkDegradeDropsOnWALFullAndTelemetryAlwaysDroppable(t *testing.T) {
	dir := t.TempDir()
	sample, _ := NewEvent(testEvent(1))
	payload, _ := jsonMarshal(sample)
	frame := int64(recordHeaderSz + len(payload))
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: frame*2 - 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wal.Append(payload); err != nil {
		t.Fatal(err)
	}
	sink, err := NewSink(SinkOptions{WAL: wal, QueueSize: 16, FsyncInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Enqueue(sample); err != nil {
		t.Fatalf("degrade enqueue should succeed: %v", err)
	}
	if err := sink.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sink.Dropped("wal_full") < 1 {
		t.Fatalf("expected wal_full drop, drops=%d", sink.Dropped("wal_full"))
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRecordAuditGapIncrementsMetricAndWritesMarker(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	sink, err := NewSink(SinkOptions{WAL: wal, QueueSize: 16, FailureMode: FailureFailClosed, FsyncInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	sink.RecordAuditGap("req-gap", "tenant-a")
	if sink.AuditGapTotal() != 1 {
		t.Fatalf("audit gap total = %d", sink.AuditGapTotal())
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		recs, _ := ReadWALRecords(dir, 0)
		found := false
		for _, rec := range recs {
			if rec.Event.EventType == EventTypeAuditGap && rec.Event.RequestID == "req-gap" {
				found = true
			}
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("audit gap marker event not written")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
}
