package ledger

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

const anchorDomain = "conflux-audit-anchor-v1"

// AnchorLeaf is a stored Merkle inclusion proof for one tenant head.
type AnchorLeaf struct {
	AnchorSeq int64
	TenantID  string
	Seq       int64
	HeadHash  string
	LeafHash  string
	LeafIndex int
	Proof     []ProofStep
}

// AnchorRecord is one signed Merkle root over all tenant head hashes.
type AnchorRecord struct {
	AnchorSeq   int64     `json:"anchor_seq"`
	Timestamp   time.Time `json:"timestamp"`
	Root        string    `json:"root"`
	TenantCount int       `json:"tenant_count"`
	KeyID       string    `json:"key_id"`
	Signature   string    `json:"signature"`
}

// AnchorMessage returns the canonical bytes signed for an anchor record.
func AnchorMessage(rec AnchorRecord) []byte {
	ts := NormalizeTime(rec.Timestamp).Format(time.RFC3339Nano)
	return []byte(fmt.Sprintf("%s\n%d\n%s\n%s\n%d", anchorDomain, rec.AnchorSeq, ts, rec.Root, rec.TenantCount))
}

// SignAnchor signs rec and populates KeyID/Signature.
func SignAnchor(s Signer, rec AnchorRecord) (AnchorRecord, error) {
	if rec.Root == "" {
		return AnchorRecord{}, errors.New("ledger: anchor root is required")
	}
	rec.Timestamp = NormalizeTime(rec.Timestamp)
	rec.KeyID = s.KeyID
	rec.Signature = base64.StdEncoding.EncodeToString(s.Sign(AnchorMessage(rec)))
	return rec, nil
}

// VerifyAnchor verifies an anchor record's signature.
func VerifyAnchor(kr *Keyring, rec AnchorRecord) error {
	if strings.TrimSpace(rec.KeyID) == "" {
		return fmt.Errorf("ledger: anchor missing key_id")
	}
	sig, err := base64.StdEncoding.DecodeString(rec.Signature)
	if err != nil {
		return fmt.Errorf("ledger: invalid anchor signature encoding: %w", err)
	}
	return kr.Verify(rec.KeyID, AnchorMessage(rec), sig)
}

// AnchorSink is the external, database-independent anchor destination.
// Implementations must be append-only; the sink must live outside the database
// host so a database compromise cannot rewrite anchored history.
type AnchorSink interface {
	AppendAnchor(ctx context.Context, rec AnchorRecord) error
	AppendRetentionCheckpoint(ctx context.Context, cp Checkpoint) error
	Close() error
}

// FileAnchorSink appends JSON lines using O_APPEND and fsyncs each record.
type FileAnchorSink struct {
	mu   sync.Mutex
	file *os.File
}

// NewFileAnchorSink opens or creates an append-only anchor file.
func NewFileAnchorSink(path string) (*FileAnchorSink, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("ledger: anchor file path is required")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("ledger: open anchor file: %w", err)
	}
	return &FileAnchorSink{file: f}, nil
}

func (s *FileAnchorSink) appendLine(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return errors.New("ledger: anchor sink closed")
	}
	if _, err := s.file.Write(append(data, '\n')); err != nil {
		return err
	}
	return s.file.Sync()
}

// AppendAnchor appends one anchor record.
func (s *FileAnchorSink) AppendAnchor(_ context.Context, rec AnchorRecord) error {
	return s.appendLine(rec)
}

// AppendRetentionCheckpoint appends one signed retention checkpoint record.
func (s *FileAnchorSink) AppendRetentionCheckpoint(_ context.Context, cp Checkpoint) error {
	return s.appendLine(cp)
}

// Close closes the underlying file.
func (s *FileAnchorSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

// WriterAnchorSink appends JSON lines to an io.Writer (used for stdout/tests).
type WriterAnchorSink struct {
	mu sync.Mutex
	w  io.Writer
}

// NewWriterAnchorSink builds a sink over w.
func NewWriterAnchorSink(w io.Writer) *WriterAnchorSink {
	return &WriterAnchorSink{w: w}
}

// NewStdoutAnchorSink writes anchors to stdout.
func NewStdoutAnchorSink() *WriterAnchorSink {
	return NewWriterAnchorSink(os.Stdout)
}

func (s *WriterAnchorSink) appendLine(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.w == nil {
		return errors.New("ledger: anchor sink nil writer")
	}
	_, err = s.w.Write(append(data, '\n'))
	return err
}

// AppendAnchor appends one anchor record.
func (s *WriterAnchorSink) AppendAnchor(_ context.Context, rec AnchorRecord) error {
	return s.appendLine(rec)
}

// AppendRetentionCheckpoint appends one signed retention checkpoint record.
func (s *WriterAnchorSink) AppendRetentionCheckpoint(_ context.Context, cp Checkpoint) error {
	return s.appendLine(cp)
}

// Close is a no-op for writer sinks.
func (s *WriterAnchorSink) Close() error { return nil }

// MemoryAnchorSink records anchors in memory for tests.
type MemoryAnchorSink struct {
	mu          sync.Mutex
	Anchors     []AnchorRecord
	Retentions  []Checkpoint
	FailAppends bool
}

// AppendAnchor records an anchor.
func (s *MemoryAnchorSink) AppendAnchor(_ context.Context, rec AnchorRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.FailAppends {
		return errors.New("ledger: sink append failed")
	}
	s.Anchors = append(s.Anchors, rec)
	return nil
}

// AppendRetentionCheckpoint records a retention checkpoint.
func (s *MemoryAnchorSink) AppendRetentionCheckpoint(_ context.Context, cp Checkpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.FailAppends {
		return errors.New("ledger: sink append failed")
	}
	s.Retentions = append(s.Retentions, cp)
	return nil
}

// Close is a no-op.
func (s *MemoryAnchorSink) Close() error { return nil }

// AnchorFileData is the parsed content of an anchor sink file.
type AnchorFileData struct {
	Anchors              []AnchorRecord
	RetentionCheckpoints []Checkpoint
}

// ParseAnchorFile parses JSONL anchor records and retention checkpoints.
func ParseAnchorFile(path string) (*AnchorFileData, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("ledger: read anchor file: %w", err)
	}
	return ParseAnchorData(data)
}

// ParseAnchorData parses JSONL anchor data.
func ParseAnchorData(data []byte) (*AnchorFileData, error) {
	out := &AnchorFileData{}
	lines := strings.Split(string(data), "\n")
	for i, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var probe map[string]json.RawMessage
		if err := json.Unmarshal([]byte(line), &probe); err != nil {
			return nil, fmt.Errorf("ledger: anchor line %d: invalid JSON: %w", i+1, err)
		}
		if _, ok := probe["anchor_seq"]; ok {
			var rec AnchorRecord
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				return nil, fmt.Errorf("ledger: anchor line %d: %w", i+1, err)
			}
			out.Anchors = append(out.Anchors, rec)
			continue
		}
		if _, ok := probe["tenant_id"]; ok {
			var cp Checkpoint
			if err := json.Unmarshal([]byte(line), &cp); err != nil {
				return nil, fmt.Errorf("ledger: retention checkpoint line %d: %w", i+1, err)
			}
			out.RetentionCheckpoints = append(out.RetentionCheckpoints, cp)
			continue
		}
		return nil, fmt.Errorf("ledger: anchor line %d: unrecognized record", i+1)
	}
	return out, nil
}

// VerifyAnchorFile verifies every anchor and retention checkpoint signature and
// enforces contiguous anchor_seq ordering starting at 1.
func VerifyAnchorFile(data *AnchorFileData, kr *Keyring) error {
	if data == nil {
		return errors.New("ledger: nil anchor file data")
	}
	var prev int64
	for _, rec := range data.Anchors {
		if rec.AnchorSeq <= prev || (prev == 0 && rec.AnchorSeq != 1) || (prev > 0 && rec.AnchorSeq != prev+1) {
			return fmt.Errorf("ledger: anchor_seq discontinuity at %d (prev %d)", rec.AnchorSeq, prev)
		}
		if err := VerifyAnchor(kr, rec); err != nil {
			return fmt.Errorf("ledger: anchor %d: %w", rec.AnchorSeq, err)
		}
		prev = rec.AnchorSeq
	}
	for _, cp := range data.RetentionCheckpoints {
		if err := VerifyCheckpoint(kr, cp); err != nil {
			return fmt.Errorf("ledger: anchor-file retention checkpoint seq %d: %w", cp.Seq, err)
		}
	}
	return nil
}
