package events

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testEvent(i int) Event {
	return Event{
		EventSchemaVersion: EventSchemaVersion,
		EventID:            "00000000-0000-7000-8000-" + pad12(i),
		EventType:          EventTypePolicyDecision,
		TenantID:           "tenant-a",
		Timestamp:          time.Unix(1700000000+int64(i), 0).UTC(),
		PolicyDecisions:    []PolicyDecisionRecord{{Stage: "authenticate", Allowed: true}},
	}
}

func pad12(i int) string {
	const digits = "0123456789abcdef"
	var out [12]byte
	for pos := 11; pos >= 0; pos-- {
		out[pos] = digits[i&0xf]
		i >>= 4
	}
	return string(out[:])
}

func TestWALRoundTripRotationAndPrune(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20, SegmentBytes: 300})
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	var ends []uint64
	for i := 0; i < 8; i++ {
		end, err := wal.AppendEvent(testEvent(i))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		ends = append(ends, end)
	}
	if err := wal.Sync(); err != nil {
		t.Fatal(err)
	}
	recs, err := ReadWALRecords(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 8 {
		t.Fatalf("records = %d, want 8", len(recs))
	}
	for i, rec := range recs {
		if rec.Event.TenantID != "tenant-a" || rec.Event.Timestamp.Unix() != 1700000000+int64(i) {
			t.Fatalf("record %d mismatch: %+v", i, rec.Event)
		}
		if rec.EndOffset != ends[i] {
			t.Fatalf("record %d end=%d want %d", i, rec.EndOffset, ends[i])
		}
	}
	partial, err := ReadWALRecords(dir, ends[2])
	if err != nil {
		t.Fatal(err)
	}
	if len(partial) != 5 {
		t.Fatalf("records after offset = %d, want 5", len(partial))
	}
	if err := wal.PruneBefore(ends[5]); err != nil {
		t.Fatal(err)
	}
	segs, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) >= 8 {
		t.Fatalf("segments were not pruned: %d", len(segs))
	}
	remaining, err := ReadWALRecords(dir, ends[5])
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 2 {
		t.Fatalf("remaining after prune/replay = %d, want 2", len(remaining))
	}
}

func TestWALTornTailRecovery(t *testing.T) {
	dir := t.TempDir()
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := wal.AppendEvent(testEvent(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := wal.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	segs, err := listSegments(dir)
	if err != nil || len(segs) == 0 {
		t.Fatalf("segments: %v %v", segs, err)
	}
	last := segs[len(segs)-1].path
	origInfo, err := os.Stat(last)
	if err != nil {
		t.Fatal(err)
	}
	// Append a torn frame header and garbage tail.
	f, err := os.OpenFile(last, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	var badHeader [8]byte
	binary.BigEndian.PutUint32(badHeader[0:4], 4096)
	binary.BigEndian.PutUint32(badHeader[4:8], 0xdeadbeef)
	_, _ = f.Write(badHeader[:])
	_, _ = f.Write([]byte("torn-tail-bytes"))
	_ = f.Close()

	wal2, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer wal2.Close()
	recs, err := ReadWALRecords(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("records after torn recovery = %d, want 3", len(recs))
	}
	newInfo, err := os.Stat(last)
	if err != nil {
		t.Fatal(err)
	}
	if newInfo.Size() != origInfo.Size() {
		t.Fatalf("torn tail not truncated: size=%d want %d", newInfo.Size(), origInfo.Size())
	}
	// CRC-corrupted last record is truncated too.
	data, err := os.ReadFile(last)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(last, data, 0o644); err != nil {
		t.Fatal(err)
	}
	removed, err := TruncateTorn(dir)
	if err != nil {
		t.Fatal(err)
	}
	if removed <= 0 {
		t.Fatalf("expected torn CRC record removal, removed=%d", removed)
	}
	recs, err = ReadWALRecords(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("records after CRC truncation = %d, want 2", len(recs))
	}
}

func TestWALMaxBytesBoundAndAckOffset(t *testing.T) {
	dir := t.TempDir()
	sample, err := NewEvent(testEvent(1))
	if err != nil {
		t.Fatal(err)
	}
	wal0, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(sample)
	frameSize := int64(recordHeaderSz + len(payload))
	wal0.Close()
	_ = os.RemoveAll(dir)
	_ = os.MkdirAll(dir, 0o755)
	wal, err := OpenWAL(WALOptions{Dir: dir, MaxBytes: frameSize + 4})
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	if _, err := wal.AppendEvent(sample); err != nil {
		t.Fatalf("first append: %v", err)
	}
	if _, err := wal.AppendEvent(sample); !errors.Is(err, ErrWALFull) {
		t.Fatalf("second append err = %v, want ErrWALFull", err)
	}
	if err := SaveAckOffset(dir, 12345); err != nil {
		t.Fatal(err)
	}
	got, err := LoadAckOffset(dir)
	if err != nil || got != 12345 {
		t.Fatalf("ack offset = %d err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, ackFileName)); err != nil {
		t.Fatal(err)
	}
}
