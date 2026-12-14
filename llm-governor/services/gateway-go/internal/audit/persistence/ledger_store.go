package persistence

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/ledger"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

func appendLedger(ctx context.Context, tx pgx.Tx, batch []events.Event) error {
	type tenantGroup struct {
		tenant string
		evs    []events.Event
	}
	groups := make(map[string]*tenantGroup)
	order := make([]string, 0)
	for _, ev := range batch {
		if strings.TrimSpace(ev.EventID) == "" {
			continue
		}
		g, ok := groups[ev.TenantID]
		if !ok {
			g = &tenantGroup{tenant: ev.TenantID}
			groups[ev.TenantID] = g
			order = append(order, ev.TenantID)
		}
		g.evs = append(g.evs, ev)
	}
	for _, tenant := range order {
		g := groups[tenant]
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, tenant); err != nil {
			return fmt.Errorf("audit ledger lock: %w", err)
		}
		var seq int64
		prevHash := ledger.GenesisHash
		err := tx.QueryRow(ctx, `SELECT seq, entry_hash FROM audit_ledger WHERE tenant_id = $1 ORDER BY seq DESC LIMIT 1`, tenant).Scan(&seq, &prevHash)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("audit ledger tail: %w", err)
		}
		ids := make([]string, 0, len(g.evs))
		seen := make(map[string]bool, len(g.evs))
		for _, ev := range g.evs {
			if !seen[ev.EventID] {
				seen[ev.EventID] = true
				ids = append(ids, ev.EventID)
			}
		}
		existing := make(map[string]bool)
		if len(ids) > 0 {
			rows, err := tx.Query(ctx, `SELECT event_id::text FROM audit_ledger WHERE tenant_id = $1 AND event_id = ANY($2::uuid[])`, tenant, ids)
			if err != nil {
				return fmt.Errorf("audit ledger existing ids: %w", err)
			}
			for rows.Next() {
				var id string
				if err := rows.Scan(&id); err != nil {
					rows.Close()
					return err
				}
				existing[id] = true
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()
		}
		for _, ev := range g.evs {
			if existing[ev.EventID] {
				continue
			}
			nextSeq := seq + 1
			entry, err := ledger.ComputeEntry(prevHash, nextSeq, ev)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `INSERT INTO audit_ledger (
				tenant_id, seq, event_id, event_schema_version, event_type, ts,
				prev_hash, entry_hash, payload
			) VALUES ($1,$2,$3::uuid,$4,$5,$6,$7,$8,$9)
			ON CONFLICT (tenant_id, event_id) DO NOTHING`,
				tenant, entry.Seq, entry.EventID, entry.EventSchemaVersion, entry.EventType,
				entry.Timestamp.UTC(), entry.PrevHash, entry.EntryHash, entry.Payload,
			)
			if err != nil {
				return fmt.Errorf("audit ledger insert: %w", err)
			}
			existing[ev.EventID] = true
			seq = entry.Seq
			prevHash = entry.EntryHash
		}
	}
	return nil
}

// LatestLedgerTail returns the tenant's tail sequence and hash.
func (s *PostgresStore) LatestLedgerTail(ctx context.Context, tenant string) (int64, string, bool, error) {
	if s == nil || s.pool == nil {
		return 0, "", false, errors.New("audit: postgres store unavailable")
	}
	var seq int64
	var hash string
	err := s.pool.QueryRow(ctx, `SELECT seq, entry_hash FROM audit_ledger WHERE tenant_id = $1 ORDER BY seq DESC LIMIT 1`, tenant).Scan(&seq, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, "", false, nil
	}
	if err != nil {
		return 0, "", false, err
	}
	return seq, hash, true, nil
}

// LedgerTenants lists tenants present in ledger, checkpoint, or anchor tables.
func (s *PostgresStore) LedgerTenants(ctx context.Context) ([]string, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("audit: postgres store unavailable")
	}
	rows, err := s.pool.Query(ctx, `SELECT tenant_id FROM audit_ledger
		UNION SELECT tenant_id FROM audit_checkpoints
		UNION SELECT tenant_id FROM audit_anchor_leaves
		ORDER BY 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var tenant string
		if err := rows.Scan(&tenant); err != nil {
			return nil, err
		}
		out = append(out, tenant)
	}
	return out, rows.Err()
}

// LoadLedgerEntries loads rows with seq greater than afterSeq in seq order.
func (s *PostgresStore) LoadLedgerEntries(ctx context.Context, tenant string, afterSeq int64) ([]ledger.Entry, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("audit: postgres store unavailable")
	}
	rows, err := s.pool.Query(ctx, `SELECT tenant_id, seq, prev_hash, entry_hash,
		event_id::text, event_schema_version, event_type, ts, payload
		FROM audit_ledger WHERE tenant_id = $1 AND seq > $2 ORDER BY seq ASC`, tenant, afterSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ledger.Entry
	for rows.Next() {
		var e ledger.Entry
		if err := rows.Scan(&e.TenantID, &e.Seq, &e.PrevHash, &e.EntryHash,
			&e.EventID, &e.EventSchemaVersion, &e.EventType, &e.Timestamp, &e.Payload); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// LoadCheckpoints loads all signed checkpoints for a tenant.
func (s *PostgresStore) LoadCheckpoints(ctx context.Context, tenant string) ([]ledger.Checkpoint, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("audit: postgres store unavailable")
	}
	rows, err := s.pool.Query(ctx, `SELECT tenant_id, seq, head_hash, checkpoint_time, key_id, signature, kind
		FROM audit_checkpoints WHERE tenant_id = $1 ORDER BY seq ASC, checkpoint_time ASC, id ASC`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ledger.Checkpoint
	for rows.Next() {
		var cp ledger.Checkpoint
		if err := rows.Scan(&cp.TenantID, &cp.Seq, &cp.HeadHash, &cp.Timestamp, &cp.KeyID, &cp.Signature, &cp.Kind); err != nil {
			return nil, err
		}
		cp.Timestamp = ledger.NormalizeTime(cp.Timestamp)
		out = append(out, cp)
	}
	return out, rows.Err()
}

// InsertCheckpoint inserts a signed checkpoint row.
func (s *PostgresStore) InsertCheckpoint(ctx context.Context, cp ledger.Checkpoint) error {
	if s == nil || s.pool == nil {
		return errors.New("audit: postgres store unavailable")
	}
	kind := cp.Kind
	if kind == "" {
		kind = ledger.KindPeriodic
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO audit_checkpoints
		(tenant_id, seq, head_hash, checkpoint_time, key_id, signature, kind)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		cp.TenantID, cp.Seq, cp.HeadHash, ledger.NormalizeTime(cp.Timestamp), cp.KeyID, cp.Signature, kind)
	return err
}

// CreateCheckpoint signs and stores a checkpoint for the tenant tail.
func (s *PostgresStore) CreateCheckpoint(ctx context.Context, signer ledger.Signer, tenant, kind string, now time.Time) (ledger.Checkpoint, error) {
	seq, hash, ok, err := s.LatestLedgerTail(ctx, tenant)
	if err != nil {
		return ledger.Checkpoint{}, err
	}
	if !ok {
		return ledger.Checkpoint{}, fmt.Errorf("audit ledger: tenant %q has no entries", tenant)
	}
	if now.IsZero() {
		now = time.Now()
	}
	if kind == "" {
		kind = ledger.KindPeriodic
	}
	cp, err := ledger.SignCheckpoint(signer, ledger.Checkpoint{
		TenantID: tenant, Seq: seq, HeadHash: hash, Timestamp: now, Kind: kind,
	})
	if err != nil {
		return ledger.Checkpoint{}, err
	}
	if err := s.InsertCheckpoint(ctx, cp); err != nil {
		return ledger.Checkpoint{}, err
	}
	return cp, nil
}

// MaybeCreateCheckpoint creates a periodic checkpoint when the entry count or
// elapsed-time trigger fires.
func (s *PostgresStore) MaybeCreateCheckpoint(ctx context.Context, signer ledger.Signer, tenant string, everyN int64, everyT time.Duration, now time.Time) (*ledger.Checkpoint, error) {
	seq, hash, ok, err := s.LatestLedgerTail(ctx, tenant)
	if err != nil || !ok {
		return nil, err
	}
	var lastSeq int64
	var lastTime time.Time
	err = s.pool.QueryRow(ctx, `SELECT seq, checkpoint_time FROM audit_checkpoints
		WHERE tenant_id = $1 ORDER BY seq DESC, checkpoint_time DESC, id DESC LIMIT 1`, tenant).Scan(&lastSeq, &lastTime)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	due := errors.Is(err, pgx.ErrNoRows)
	if !due {
		if everyN > 0 && seq-lastSeq >= everyN {
			due = true
		}
		if everyT > 0 && now.Sub(lastTime) >= everyT {
			due = true
		}
	}
	if !due {
		return nil, nil
	}
	cp, err := ledger.SignCheckpoint(signer, ledger.Checkpoint{
		TenantID: tenant, Seq: seq, HeadHash: hash, Timestamp: now, Kind: ledger.KindPeriodic,
	})
	if err != nil {
		return nil, err
	}
	if err := s.InsertCheckpoint(ctx, cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

// CreateRetentionCheckpoint signs a retention checkpoint covering the whole
// prefix whose entries are older than retentionDays, stores it, and writes it
// to the external anchor sink.
func (s *PostgresStore) CreateRetentionCheckpoint(ctx context.Context, signer ledger.Signer, sink ledger.AnchorSink, tenant string, retentionDays int, now time.Time) (ledger.Checkpoint, error) {
	if s == nil || s.pool == nil {
		return ledger.Checkpoint{}, errors.New("audit: postgres store unavailable")
	}
	if sink == nil {
		return ledger.Checkpoint{}, errors.New("audit ledger: anchor sink is required for retention checkpoint")
	}
	if now.IsZero() {
		now = time.Now()
	}
	if retentionDays < 0 {
		retentionDays = 0
	}
	cutoff := now.UTC().Add(-time.Duration(retentionDays) * 24 * time.Hour)
	var seq int64
	var hash string
	err := s.pool.QueryRow(ctx, `SELECT seq, entry_hash FROM audit_ledger
		WHERE tenant_id = $1 AND ts < $2 ORDER BY seq DESC LIMIT 1`, tenant, cutoff).Scan(&seq, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Checkpoint{}, fmt.Errorf("audit ledger: no entries older than retention window for tenant %q", tenant)
	}
	if err != nil {
		return ledger.Checkpoint{}, err
	}
	cp, err := ledger.SignCheckpoint(signer, ledger.Checkpoint{
		TenantID: tenant, Seq: seq, HeadHash: hash, Timestamp: now, Kind: ledger.KindRetention,
	})
	if err != nil {
		return ledger.Checkpoint{}, err
	}
	if err := s.InsertCheckpoint(ctx, cp); err != nil {
		return ledger.Checkpoint{}, err
	}
	if err := sink.AppendRetentionCheckpoint(ctx, cp); err != nil {
		return ledger.Checkpoint{}, fmt.Errorf("audit ledger: append retention checkpoint to anchor sink: %w", err)
	}
	return cp, nil
}

// PurgeAuditLedger invokes the SQL retention procedure, which refuses without
// a signed retention checkpoint, deletes only the prefix, and appends an
// admin.retention audit event inside the chain.
func (s *PostgresStore) PurgeAuditLedger(ctx context.Context, tenant, actor string) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("audit: postgres store unavailable")
	}
	if strings.TrimSpace(actor) == "" {
		actor = "system"
	}
	var deleted int64
	if err := s.pool.QueryRow(ctx, `SELECT purge_audit_ledger($1, $2)`, tenant, actor).Scan(&deleted); err != nil {
		return 0, err
	}
	return deleted, nil
}

// CreateAnchor builds a Merkle tree over all tenant head hashes, signs the
// root, stores leaves/proofs, and appends the signed record to the sink.
func (s *PostgresStore) CreateAnchor(ctx context.Context, signer ledger.Signer, sink ledger.AnchorSink, now time.Time) (ledger.AnchorRecord, error) {
	if s == nil || s.pool == nil {
		return ledger.AnchorRecord{}, errors.New("audit: postgres store unavailable")
	}
	if sink == nil {
		return ledger.AnchorRecord{}, errors.New("audit ledger: anchor sink is required")
	}
	if now.IsZero() {
		now = time.Now()
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ledger.AnchorRecord{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "__conflux_audit_anchor__"); err != nil {
		return ledger.AnchorRecord{}, err
	}
	rows, err := tx.Query(ctx, `SELECT DISTINCT ON (tenant_id) tenant_id, seq, entry_hash
		FROM audit_ledger ORDER BY tenant_id ASC, seq DESC`)
	if err != nil {
		return ledger.AnchorRecord{}, err
	}
	type tenantHead struct {
		tenant string
		seq    int64
		hash   string
	}
	var heads []tenantHead
	for rows.Next() {
		var h tenantHead
		if err := rows.Scan(&h.tenant, &h.seq, &h.hash); err != nil {
			rows.Close()
			return ledger.AnchorRecord{}, err
		}
		heads = append(heads, h)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return ledger.AnchorRecord{}, err
	}
	rows.Close()
	if len(heads) == 0 {
		return ledger.AnchorRecord{}, errors.New("audit ledger: no tenant heads to anchor")
	}
	leaves := make([]string, len(heads))
	for i, h := range heads {
		leaves[i] = ledger.LeafHash(h.tenant, h.hash)
	}
	root, err := ledger.BuildMerkleRoot(leaves)
	if err != nil {
		return ledger.AnchorRecord{}, err
	}
	var anchorSeq int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(anchor_seq), 0) + 1 FROM audit_anchors`).Scan(&anchorSeq); err != nil {
		return ledger.AnchorRecord{}, err
	}
	rec, err := ledger.SignAnchor(signer, ledger.AnchorRecord{
		AnchorSeq: anchorSeq, Timestamp: now, Root: root, TenantCount: len(heads),
	})
	if err != nil {
		return ledger.AnchorRecord{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO audit_anchors
		(anchor_seq, anchor_time, root, tenant_count, key_id, signature)
		VALUES ($1,$2,$3,$4,$5,$6)`,
		rec.AnchorSeq, ledger.NormalizeTime(rec.Timestamp), rec.Root, rec.TenantCount, rec.KeyID, rec.Signature); err != nil {
		return ledger.AnchorRecord{}, err
	}
	for i, h := range heads {
		proof, err := ledger.BuildMerkleProof(leaves, i)
		if err != nil {
			return ledger.AnchorRecord{}, err
		}
		proofJSON, err := json.Marshal(proof.Steps)
		if err != nil {
			return ledger.AnchorRecord{}, err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO audit_anchor_leaves
			(anchor_seq, tenant_id, seq, head_hash, leaf_hash, leaf_index, proof)
			VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb)`,
			anchorSeq, h.tenant, h.seq, h.hash, leaves[i], i, string(proofJSON)); err != nil {
			return ledger.AnchorRecord{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return ledger.AnchorRecord{}, err
	}
	if err := sink.AppendAnchor(ctx, rec); err != nil {
		return ledger.AnchorRecord{}, fmt.Errorf("audit ledger: append anchor to sink: %w", err)
	}
	return rec, nil
}

// LoadAnchorLeaves loads stored inclusion proofs for a tenant.
func (s *PostgresStore) LoadAnchorLeaves(ctx context.Context, tenant string) ([]ledger.AnchorLeaf, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("audit: postgres store unavailable")
	}
	rows, err := s.pool.Query(ctx, `SELECT l.anchor_seq, l.tenant_id, l.seq, l.head_hash,
		l.leaf_hash, l.leaf_index, l.proof
		FROM audit_anchor_leaves l
		JOIN audit_anchors a ON a.anchor_seq = l.anchor_seq
		WHERE l.tenant_id = $1 ORDER BY l.anchor_seq ASC`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ledger.AnchorLeaf
	for rows.Next() {
		var leaf ledger.AnchorLeaf
		var proofRaw []byte
		if err := rows.Scan(&leaf.AnchorSeq, &leaf.TenantID, &leaf.Seq, &leaf.HeadHash,
			&leaf.LeafHash, &leaf.LeafIndex, &proofRaw); err != nil {
			return nil, err
		}
		if len(proofRaw) > 0 {
			if err := json.Unmarshal(proofRaw, &leaf.Proof); err != nil {
				return nil, fmt.Errorf("audit anchor leaf proof: %w", err)
			}
		}
		out = append(out, leaf)
	}
	return out, rows.Err()
}

// RecordVerificationResult stores the latest auditverify outcome per tenant.
func (s *PostgresStore) RecordVerificationResult(ctx context.Context, tenant string, passed bool, firstBadSeq int64, reason string, verifiedAt time.Time) error {
	if s == nil || s.pool == nil {
		return errors.New("audit: postgres store unavailable")
	}
	if verifiedAt.IsZero() {
		verifiedAt = time.Now()
	}
	var bad *int64
	if !passed {
		seq := firstBadSeq
		bad = &seq
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO audit_verification_results
		(tenant_id, verified_at, passed, first_bad_seq, reason)
		VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (tenant_id) DO UPDATE SET
			verified_at = EXCLUDED.verified_at,
			passed = EXCLUDED.passed,
			first_bad_seq = EXCLUDED.first_bad_seq,
			reason = EXCLUDED.reason`,
		tenant, verifiedAt.UTC(), passed, bad, reason)
	return err
}

// VerificationSummary is the persisted last verification result.
type VerificationSummary struct {
	VerifiedAt  time.Time `json:"verified_at"`
	Passed      bool      `json:"passed"`
	FirstBadSeq *int64    `json:"first_bad_seq,omitempty"`
	Reason      string    `json:"reason,omitempty"`
}

// AuditStatusResult is the admin audit status response payload.
type AuditStatusResult struct {
	Tenant             string               `json:"tenant"`
	HeadSeq            int64                `json:"head_seq"`
	LastCheckpointTime *time.Time           `json:"last_checkpoint_time,omitempty"`
	LastCheckpointSeq  *int64               `json:"last_checkpoint_seq,omitempty"`
	LastVerification   *VerificationSummary `json:"last_verification,omitempty"`
}

// AuditStatus gathers read-only per-tenant ledger status.
func (s *PostgresStore) AuditStatus(ctx context.Context, tenant string) (AuditStatusResult, error) {
	if s == nil || s.pool == nil {
		return AuditStatusResult{}, errors.New("audit: postgres store unavailable")
	}
	res := AuditStatusResult{Tenant: tenant}
	var headSeq int64
	err := s.pool.QueryRow(ctx, `SELECT seq FROM audit_ledger WHERE tenant_id = $1 ORDER BY seq DESC LIMIT 1`, tenant).Scan(&headSeq)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return AuditStatusResult{}, err
	}
	if err == nil {
		res.HeadSeq = headSeq
	}
	var cpSeq int64
	var cpTime time.Time
	err = s.pool.QueryRow(ctx, `SELECT seq, checkpoint_time FROM audit_checkpoints
		WHERE tenant_id = $1 ORDER BY checkpoint_time DESC, id DESC LIMIT 1`, tenant).Scan(&cpSeq, &cpTime)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return AuditStatusResult{}, err
	}
	if err == nil {
		cpTime = ledger.NormalizeTime(cpTime)
		res.LastCheckpointTime = &cpTime
		res.LastCheckpointSeq = &cpSeq
	}
	var vs VerificationSummary
	err = s.pool.QueryRow(ctx, `SELECT verified_at, passed, first_bad_seq, reason
		FROM audit_verification_results WHERE tenant_id = $1`, tenant).Scan(&vs.VerifiedAt, &vs.Passed, &vs.FirstBadSeq, &vs.Reason)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return AuditStatusResult{}, err
	}
	if err == nil {
		vs.VerifiedAt = ledger.NormalizeTime(vs.VerifiedAt)
		res.LastVerification = &vs
	}
	return res, nil
}

// LoadRoutingEvents returns routing.decision events for decision replay.
func (s *PostgresStore) LoadRoutingEvents(ctx context.Context, tenant string, since *time.Time) ([]events.Event, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("audit: postgres store unavailable")
	}
	var sinceArg any
	if since != nil {
		sinceArg = since.UTC()
	}
	rows, err := s.pool.Query(ctx, `SELECT payload::text FROM execution_events
		WHERE event_type = 'routing.decision'
		  AND ($1 = '' OR tenant_id = $1)
		  AND ($2::timestamptz IS NULL OR ts >= $2)
		ORDER BY ts ASC, event_id ASC`, tenant, sinceArg)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []events.Event
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		var ev events.Event
		if err := json.Unmarshal([]byte(payload), &ev); err != nil {
			return nil, fmt.Errorf("audit replay: decode routing event: %w", err)
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// LoadConfigSnapshot returns a content-addressed config snapshot body.
func (s *PostgresStore) LoadConfigSnapshot(ctx context.Context, sha256Hex string) (body string, kind string, found bool, err error) {
	if s == nil || s.pool == nil {
		return "", "", false, errors.New("audit: postgres store unavailable")
	}
	err = s.pool.QueryRow(ctx, `SELECT kind, body FROM config_snapshots WHERE sha256 = $1`, sha256Hex).Scan(&kind, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return body, kind, true, nil
}

// RunCheckpointLoop periodically creates checkpoints for all tenants with tails.
func (s *PostgresStore) RunCheckpointLoop(ctx context.Context, signer ledger.Signer, everyN int64, everyT, poll time.Duration, logger *slog.Logger) {
	if s == nil || poll <= 0 {
		poll = time.Second
	}
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tenants, err := s.LedgerTenants(ctx)
			if err != nil {
				if logger != nil {
					logger.Warn("checkpoint tenant scan failed", "err", err)
				}
				continue
			}
			now := time.Now()
			for _, tenant := range tenants {
				if _, err := s.MaybeCreateCheckpoint(ctx, signer, tenant, everyN, everyT, now); err != nil && logger != nil {
					logger.Warn("checkpoint failed", "tenant", tenant, "err", err)
				}
			}
		}
	}
}

// RunAnchorLoop periodically anchors all tenant heads to the external sink.
func (s *PostgresStore) RunAnchorLoop(ctx context.Context, signer ledger.Signer, sink ledger.AnchorSink, interval time.Duration, logger *slog.Logger) {
	if s == nil || interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.CreateAnchor(ctx, signer, sink, time.Now()); err != nil && logger != nil {
				logger.Warn("audit anchor failed", "err", err)
			}
		}
	}
}

// EnsurePool exposes a helper to construct a store from an existing pool.
func NewPostgresStoreFromPool(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}
