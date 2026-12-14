package ledger

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Checkpoint kinds.
const (
	KindPeriodic  = "periodic"
	KindRetention = "retention"
)

const checkpointDomain = "conflux-audit-checkpoint-v1"

// Checkpoint is a signed per-tenant chain head. Signature signs
// (tenant_id, seq, head_hash, timestamp) with Ed25519.
type Checkpoint struct {
	TenantID  string    `json:"tenant_id"`
	Seq       int64     `json:"seq"`
	HeadHash  string    `json:"head_hash"`
	Timestamp time.Time `json:"timestamp"`
	KeyID     string    `json:"key_id"`
	Signature string    `json:"signature,omitempty"`
	Kind      string    `json:"kind,omitempty"`
}

// NormalizeTime truncates to Postgres microsecond precision in UTC so signed
// messages survive database round trips unchanged.
func NormalizeTime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

// CheckpointMessage returns the canonical bytes signed by a checkpoint.
func CheckpointMessage(cp Checkpoint) []byte {
	ts := NormalizeTime(cp.Timestamp).Format(time.RFC3339Nano)
	return []byte(fmt.Sprintf("%s\n%s\n%d\n%s\n%s", checkpointDomain, cp.TenantID, cp.Seq, cp.HeadHash, ts))
}

// SignCheckpoint signs cp and returns it with KeyID/Signature populated.
func SignCheckpoint(s Signer, cp Checkpoint) (Checkpoint, error) {
	if cp.TenantID == "" {
		return Checkpoint{}, errors.New("ledger: checkpoint tenant_id is required")
	}
	if cp.HeadHash == "" {
		return Checkpoint{}, errors.New("ledger: checkpoint head_hash is required")
	}
	cp.Timestamp = NormalizeTime(cp.Timestamp)
	if cp.Timestamp.IsZero() {
		cp.Timestamp = NormalizeTime(time.Now())
	}
	if cp.Kind == "" {
		cp.Kind = KindPeriodic
	}
	cp.KeyID = s.KeyID
	cp.Signature = base64.StdEncoding.EncodeToString(s.Sign(CheckpointMessage(cp)))
	return cp, nil
}

// VerifyCheckpoint verifies the Ed25519 signature and key_id of a checkpoint.
func VerifyCheckpoint(kr *Keyring, cp Checkpoint) error {
	if strings.TrimSpace(cp.KeyID) == "" {
		return fmt.Errorf("ledger: checkpoint missing key_id")
	}
	sig, err := base64.StdEncoding.DecodeString(cp.Signature)
	if err != nil {
		return fmt.Errorf("ledger: invalid checkpoint signature encoding: %w", err)
	}
	return kr.Verify(cp.KeyID, CheckpointMessage(cp), sig)
}
