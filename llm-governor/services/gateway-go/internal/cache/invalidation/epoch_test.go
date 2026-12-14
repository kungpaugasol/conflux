package invalidation

import "testing"

func TestMemoryEpochInvalidateChangesEpoch(t *testing.T) {
	tracker := NewMemoryEpoch("1")
	first := tracker.Epoch("tenant-a")
	if first != "1" {
		t.Fatalf("initial epoch = %q", first)
	}
	if tracker.Epoch("tenant-b") != "1" {
		t.Fatal("tenant-b should start at base epoch")
	}
	next := tracker.Invalidate("tenant-a")
	if next == first || next != "1-1" {
		t.Fatalf("invalidated epoch = %q", next)
	}
	if tracker.Epoch("tenant-a") != next {
		t.Fatal("epoch bump not visible")
	}
	if tracker.Epoch("tenant-b") != "1" {
		t.Fatal("tenant-b epoch should not change")
	}
}
