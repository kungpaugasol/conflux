package events

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeInserter struct {
	mu            sync.Mutex
	seen          map[string]int
	insertCalls   int
	failRemaining int
	failures      int
}

func newFakeInserter() *fakeInserter {
	return &fakeInserter{seen: make(map[string]int)}
}

func (f *fakeInserter) InsertEvents(ctx context.Context, evs []Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.insertCalls++
	if f.failRemaining > 0 {
		f.failRemaining--
		f.failures++
		return errors.New("postgres down")
	}
	for _, ev := range evs {
		// Simulates ON CONFLICT (event_id) DO NOTHING storage semantics.
		if f.seen[ev.EventID] == 0 {
			f.seen[ev.EventID] = 1
		} else {
			f.seen[ev.EventID]++
		}
	}
	return nil
}

func (f *fakeInserter) setFailures(n int) {
	f.mu.Lock()
	f.failRemaining = n
	f.mu.Unlock()
}

func (f *fakeInserter) count(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen[id]
}

func (f *fakeInserter) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.seen)
}

func (f *fakeInserter) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.insertCalls
}

func TestShipperShipsPersistsAckAndDoesNotResend(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	sink, err := NewSink(SinkOptions{WAL: wal, QueueSize: 64, FsyncInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for i := 0; i < 12; i++ {
		ev, _ := NewEvent(testEvent(i))
		ids[ev.EventID] = true
		if err := sink.Enqueue(ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	inserter := newFakeInserter()
	shipper, err := NewShipper(ShipperOptions{WAL: wal, Inserter: inserter, BatchSize: 5})
	if err != nil {
		t.Fatal(err)
	}
	shipped, err := shipper.ShipOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if shipped != 12 || inserter.total() != 12 {
		t.Fatalf("shipped=%d stored=%d", shipped, inserter.total())
	}
	ack := shipper.AckOffset()
	if ack == 0 {
		t.Fatal("ack offset not persisted")
	}
	if got, err := LoadAckOffset(dir); err != nil || got != ack {
		t.Fatalf("ack file=%d err=%v want %d", got, err, ack)
	}
	// Restart: new shipper resumes from persisted ack and does not resend.
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	wal2, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer wal2.Close()
	shipper2, err := NewShipper(ShipperOptions{WAL: wal2, Inserter: inserter, BatchSize: 5})
	if err != nil {
		t.Fatal(err)
	}
	if shipper2.AckOffset() != ack {
		t.Fatalf("restarted ack=%d want %d", shipper2.AckOffset(), ack)
	}
	beforeCalls := inserter.calls()
	n, err := shipper2.ShipOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 || inserter.calls() != beforeCalls {
		t.Fatalf("restart resent events: n=%d calls=%d->%d", n, beforeCalls, inserter.calls())
	}
	for id := range ids {
		if inserter.count(id) != 1 {
			t.Fatalf("event %s stored %d times", id, inserter.count(id))
		}
	}
}

func TestShipperPostgresOutageThenRecovery(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	sink, err := NewSink(SinkOptions{WAL: wal, QueueSize: 64, FsyncInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		ev, _ := NewEvent(testEvent(i))
		if err := sink.Enqueue(ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	inserter := newFakeInserter()
	inserter.setFailures(3)
	shipper, err := NewShipper(ShipperOptions{
		WAL: wal, Inserter: inserter, BatchSize: 4,
		PollInterval: 5 * time.Millisecond, RetryMin: 5 * time.Millisecond, RetryMax: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		shipper.Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(3 * time.Second)
	for inserter.total() < 8 {
		if time.Now().After(deadline) {
			t.Fatalf("shipper did not recover: stored=%d failures=%d", inserter.total(), inserter.failures)
		}
		time.Sleep(5 * time.Millisecond)
	}
	inserter.mu.Lock()
	failures := inserter.failures
	inserter.mu.Unlock()
	if failures < 3 {
		t.Fatalf("expected retries during outage, failures=%d", failures)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shipper did not stop")
	}
}

func TestPhase7Kill9HelperProcess(t *testing.T) {
	if os.Getenv("PHASE7_HELPER") != "1" {
		t.Skip("subprocess helper only")
	}
	dir := os.Getenv("PHASE7_WAL_DIR")
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 64 << 20})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	sink, err := NewSink(SinkOptions{WAL: wal, QueueSize: 64, FsyncInterval: time.Hour})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	for i := 0; ; i++ {
		id, err := NewUUIDv7()
		if err != nil {
			os.Exit(2)
		}
		ev := Event{
			EventSchemaVersion: EventSchemaVersion,
			EventID:            id,
			EventType:          EventTypePolicyDecision,
			TenantID:           "tenant-kill",
			RequestID:          fmt.Sprintf("req-%d", i),
			Timestamp:          time.Now().UTC(),
			PolicyDecisions:    []PolicyDecisionRecord{{Stage: "authenticate", Allowed: true}},
		}
		if err := sink.Enqueue(ev); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		if err := sink.Sync(context.Background()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Fprintf(os.Stdout, "ACKED %s\n", id)
		_ = os.Stdout.Sync()
	}
}

func TestKill9SimulationAckedEventsDeliveredExactlyOnce(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestPhase7Kill9HelperProcess$")
	cmd.Env = append(os.Environ(), "PHASE7_HELPER=1", "PHASE7_WAL_DIR="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var acked []string
	reader := bufio.NewReader(stdout)
	for len(acked) < 30 {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read helper output after %d acked: %v", len(acked), err)
		}
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "ACKED ") {
			acked = append(acked, strings.TrimPrefix(line, "ACKED "))
		}
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	if len(acked) < 30 {
		t.Fatalf("acked = %d, want >=30", len(acked))
	}
	// Restart: recover torn tail and deliver every acked event exactly once.
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	inserter := newFakeInserter()
	shipper, err := NewShipper(ShipperOptions{WAL: wal, Inserter: inserter, BatchSize: 7})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shipper.ShipOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	ackedSet := make(map[string]bool, len(acked))
	for _, id := range acked {
		ackedSet[id] = true
		if inserter.count(id) != 1 {
			t.Fatalf("acked event %s delivered %d times", id, inserter.count(id))
		}
	}
	// Re-run shipping after restart: no acked event is duplicated.
	beforeCalls := inserter.calls()
	if _, err := shipper.ShipOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if inserter.calls() != beforeCalls {
		t.Fatalf("restart re-shipped events: calls %d -> %d", beforeCalls, inserter.calls())
	}
	for id := range ackedSet {
		if inserter.count(id) != 1 {
			t.Fatalf("duplicate delivery for %s", id)
		}
	}
}
