// Package integrity verifies audit chains, signed checkpoints, external
// anchors, and replays recorded routing decisions.
package integrity

import (
	"context"
	"encoding/json"
	"errors"
	"sort"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/ledger"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

// Reader is the read surface needed for ledger verification.
type Reader interface {
	LedgerTenants(ctx context.Context) ([]string, error)
	LoadLedgerEntries(ctx context.Context, tenant string, afterSeq int64) ([]ledger.Entry, error)
	LoadCheckpoints(ctx context.Context, tenant string) ([]ledger.Checkpoint, error)
	LoadAnchorLeaves(ctx context.Context, tenant string) ([]ledger.AnchorLeaf, error)
}

// VerifyOptions controls verification scope.
type VerifyOptions struct {
	Tenant          string
	SinceCheckpoint bool
	AnchorFile      string
	Keyring         *ledger.Keyring
}

// TenantResult is the per-tenant verification outcome.
type TenantResult struct {
	Tenant      string `json:"tenant"`
	Passed      bool   `json:"passed"`
	FirstBadSeq int64  `json:"first_bad_seq"`
	Reason      string `json:"reason,omitempty"`
	Entries     int64  `json:"entries"`
	HeadSeq     int64  `json:"head_seq"`
	HeadHash    string `json:"head_hash,omitempty"`
}

// Report is the full verification output.
type Report struct {
	Tenants     []TenantResult `json:"tenants"`
	AnchorError string         `json:"anchor_error,omitempty"`
	Passed      bool           `json:"passed"`
}

type anchorVerifyContext struct {
	data   *ledger.AnchorFileData
	bySeq  map[int64]ledger.AnchorRecord
	errMsg string
}

// Verify recomputes chains, checks checkpoint signatures, gaps, and anchors.
func Verify(ctx context.Context, reader Reader, opts VerifyOptions) (Report, error) {
	if reader == nil {
		return Report{}, errors.New("integrity: nil reader")
	}
	kr := opts.Keyring
	if kr == nil {
		kr = ledger.NewKeyring()
	}
	tenants, err := reader.LedgerTenants(ctx)
	if err != nil {
		return Report{}, err
	}
	if opts.Tenant != "" {
		tenants = []string{opts.Tenant}
	} else {
		sort.Strings(tenants)
	}
	anchorCtx := &anchorVerifyContext{bySeq: make(map[int64]ledger.AnchorRecord)}
	if opts.AnchorFile != "" {
		data, err := ledger.ParseAnchorFile(opts.AnchorFile)
		if err != nil {
			anchorCtx.errMsg = err.Error()
		} else if len(data.Anchors) == 0 {
			anchorCtx.errMsg = "anchor file contains no anchors"
		} else if err := ledger.VerifyAnchorFile(data, kr); err != nil {
			anchorCtx.errMsg = err.Error()
		} else {
			anchorCtx.data = data
			for _, rec := range data.Anchors {
				anchorCtx.bySeq[rec.AnchorSeq] = rec
			}
		}
	}
	report := Report{Passed: true}
	if anchorCtx.errMsg != "" {
		report.AnchorError = anchorCtx.errMsg
		report.Passed = false
	}
	for _, tenant := range tenants {
		res := verifyTenant(ctx, reader, tenant, opts, kr, anchorCtx)
		if !res.Passed {
			report.Passed = false
		}
		report.Tenants = append(report.Tenants, res)
	}
	return report, nil
}

func verifyTenant(ctx context.Context, reader Reader, tenant string, opts VerifyOptions, kr *ledger.Keyring, anchorCtx *anchorVerifyContext) TenantResult {
	res := TenantResult{Tenant: tenant}
	fail := func(seq int64, reason string) TenantResult {
		res.Passed = false
		res.FirstBadSeq = seq
		res.Reason = reason
		return res
	}
	checkpoints, err := reader.LoadCheckpoints(ctx, tenant)
	if err != nil {
		return fail(0, "load_checkpoints: "+err.Error())
	}
	sort.SliceStable(checkpoints, func(i, j int) bool {
		if checkpoints[i].Seq != checkpoints[j].Seq {
			return checkpoints[i].Seq < checkpoints[j].Seq
		}
		return checkpoints[i].Timestamp.Before(checkpoints[j].Timestamp)
	})
	for _, cp := range checkpoints {
		if err := ledger.VerifyCheckpoint(kr, cp); err != nil {
			reason := "invalid_checkpoint_signature"
			if errors.Is(err, ledger.ErrUnknownKeyID) {
				reason = "unknown_key_id"
			}
			return fail(cp.Seq, reason+": "+err.Error())
		}
	}

	startSeq := int64(0)
	startHash := ledger.GenesisHash
	hasRetentionStart := false
	var retentionCP *ledger.Checkpoint
	for i := range checkpoints {
		if checkpoints[i].Kind == ledger.KindRetention {
			cp := checkpoints[i]
			if retentionCP == nil || cp.Seq > retentionCP.Seq || (cp.Seq == retentionCP.Seq && cp.Timestamp.After(retentionCP.Timestamp)) {
				retentionCP = &cp
			}
		}
	}
	if opts.SinceCheckpoint && len(checkpoints) > 0 {
		latest := checkpoints[len(checkpoints)-1]
		for _, cp := range checkpoints {
			if cp.Seq > latest.Seq || (cp.Seq == latest.Seq && cp.Timestamp.After(latest.Timestamp)) {
				latest = cp
			}
		}
		startSeq = latest.Seq
		startHash = latest.HeadHash
		hasRetentionStart = latest.Kind == ledger.KindRetention
	} else if retentionCP != nil {
		startSeq = retentionCP.Seq
		startHash = retentionCP.HeadHash
		hasRetentionStart = true
	}

	if opts.SinceCheckpoint && startSeq > 0 && !hasRetentionStart {
		checkRows, err := reader.LoadLedgerEntries(ctx, tenant, startSeq-1)
		if err != nil {
			return fail(startSeq, "load_checkpoint_row: "+err.Error())
		}
		if len(checkRows) == 0 || checkRows[0].Seq != startSeq {
			return fail(startSeq, "checkpoint_row_missing")
		}
		row := checkRows[0]
		if row.EntryHash != startHash || ledger.EntryHash(row.PrevHash, []byte(row.Payload)) != row.EntryHash {
			return fail(startSeq, "checkpoint_row_hash_mismatch")
		}
	}
	entries, err := reader.LoadLedgerEntries(ctx, tenant, startSeq)
	if err != nil {
		return fail(startSeq, "load_entries: "+err.Error())
	}
	hashes := map[int64]string{startSeq: startHash}
	expectedSeq := startSeq + 1
	prevHash := startHash
	lastSeq := startSeq
	lastHash := startHash
	for _, row := range entries {
		if row.Seq != expectedSeq {
			if row.Seq > expectedSeq {
				return fail(expectedSeq, "missing_seq")
			}
			return fail(row.Seq, "out_of_order_or_duplicate_seq")
		}
		if row.PrevHash != prevHash {
			return fail(row.Seq, "prev_hash_mismatch")
		}
		computed := ledger.EntryHash(prevHash, []byte(row.Payload))
		if computed != row.EntryHash {
			return fail(row.Seq, "entry_hash_mismatch")
		}
		var ev events.Event
		if err := json.Unmarshal([]byte(row.Payload), &ev); err != nil {
			return fail(row.Seq, "payload_decode_error")
		}
		if ev.TenantID != tenant || ev.EventID != row.EventID || ev.EventType != row.EventType || int(ev.EventSchemaVersion) != row.EventSchemaVersion {
			return fail(row.Seq, "payload_field_mismatch")
		}
		hashes[row.Seq] = row.EntryHash
		prevHash = row.EntryHash
		lastSeq = row.Seq
		lastHash = row.EntryHash
		expectedSeq = row.Seq + 1
		res.Entries++
	}
	res.HeadSeq = lastSeq
	res.HeadHash = lastHash

	for _, cp := range checkpoints {
		if cp.Seq < startSeq && hasRetentionStart {
			continue
		}
		if cp.Seq == startSeq {
			if cp.HeadHash != startHash {
				return fail(cp.Seq, "checkpoint_head_mismatch")
			}
			continue
		}
		if cp.Seq > lastSeq {
			return fail(cp.Seq, "truncated_tail")
		}
		hashAt, ok := hashes[cp.Seq]
		if !ok {
			if hasRetentionStart && cp.Seq < startSeq {
				continue
			}
			return fail(cp.Seq, "missing_seq_for_checkpoint")
		}
		if cp.HeadHash != hashAt {
			return fail(cp.Seq, "checkpoint_head_mismatch")
		}
	}

	if opts.AnchorFile != "" {
		if anchorCtx.errMsg != "" {
			return fail(0, "anchor_file: "+anchorCtx.errMsg)
		}
		leaves, err := reader.LoadAnchorLeaves(ctx, tenant)
		if err != nil {
			return fail(0, "load_anchor_leaves: "+err.Error())
		}
		matched := false
		for i := len(leaves) - 1; i >= 0; i-- {
			leaf := leaves[i]
			rec, ok := anchorCtx.bySeq[leaf.AnchorSeq]
			if !ok {
				continue
			}
			matched = true
			if leaf.LeafHash != ledger.LeafHash(tenant, leaf.HeadHash) {
				return fail(leaf.Seq, "anchor_leaf_hash_mismatch")
			}
			if err := ledger.VerifyMerkleProof(rec.Root, ledger.MerkleProof{LeafHash: leaf.LeafHash, Steps: leaf.Proof}); err != nil {
				return fail(leaf.Seq, "anchor_proof_invalid")
			}
			if leaf.Seq == startSeq {
				if leaf.HeadHash != startHash {
					return fail(leaf.Seq, "anchor_head_mismatch")
				}
			} else if leaf.Seq > startSeq {
				hashAt, ok := hashes[leaf.Seq]
				if !ok {
					return fail(leaf.Seq, "anchor_seq_missing")
				}
				if hashAt != leaf.HeadHash {
					return fail(leaf.Seq, "anchor_head_mismatch")
				}
			}
			break
		}
		if !matched {
			seq := lastSeq
			if seq == 0 {
				seq = startSeq
			}
			return fail(seq, "anchor_proof_missing")
		}
	}
	res.Passed = true
	return res
}
