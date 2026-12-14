// Package ledger implements the Phase 7 tamper-evident audit ledger primitives:
// canonical hashing, Ed25519 checkpoints/anchors, Merkle proofs and anchor
// sinks.
package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

// GenesisHash is the prev_hash used for the first entry of a tenant chain.
var GenesisHash = strings.Repeat("0", 64)

// Entry is one audit_ledger row.
type Entry struct {
	TenantID           string
	Seq                int64
	PrevHash           string
	EntryHash          string
	EventID            string
	EventSchemaVersion int
	EventType          string
	Timestamp          time.Time
	Payload            string
}

// CanonicalEventBytes returns the deterministic, versioned serialization of an
// event that is committed to by entry_hash. event_schema_version is part of
// the serialized bytes. The event struct has no maps, so encoding/json emits a
// deterministic field order; timestamps are normalized to UTC.
func CanonicalEventBytes(ev events.Event) ([]byte, error) {
	ev.Timestamp = ev.Timestamp.UTC()
	return json.Marshal(ev)
}

// EntryHash computes SHA-256(prev_hash || canonical_serialization(event)).
func EntryHash(prevHash string, payload []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(prevHash))
	_, _ = h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeEntry builds a ledger entry and its hash for seq.
func ComputeEntry(prevHash string, seq int64, ev events.Event) (Entry, error) {
	payload, err := CanonicalEventBytes(ev)
	if err != nil {
		return Entry{}, fmt.Errorf("ledger: canonical event: %w", err)
	}
	if ev.EventID == "" {
		return Entry{}, errors.New("ledger: event_id is required")
	}
	hash := EntryHash(prevHash, payload)
	return Entry{
		TenantID:           ev.TenantID,
		Seq:                seq,
		PrevHash:           prevHash,
		EntryHash:          hash,
		EventID:            ev.EventID,
		EventSchemaVersion: int(ev.EventSchemaVersion),
		EventType:          ev.EventType,
		Timestamp:          ev.Timestamp.UTC(),
		Payload:            string(payload),
	}, nil
}
