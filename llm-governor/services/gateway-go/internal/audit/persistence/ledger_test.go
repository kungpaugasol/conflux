package persistence_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/integrity"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/ledger"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

var ledgerEventSeq atomic.Uint64

func ledgerEvent(t *testing.T, tenant string, ts time.Time, eventType string) events.Event {
	t.Helper()
	n := ledgerEventSeq.Add(1)
	id := fmt.Sprintf("01920000-0000-7000-8000-%012x", n)
	if eventType == "" {
		eventType = events.EventTypePolicyDecision
	}
	ev, err := events.NewEvent(events.Event{
		EventSchemaVersion:   events.EventSchemaVersion,
		EventID:              id,
		RequestID:            fmt.Sprintf("req-ledger-%d", n),
		TenantID:             tenant,
		KeyID:                "key-1",
		Timestamp:            ts.UTC(),
		EventType:            eventType,
		RequestedModel:       "standard",
		SelectedProvider:     "p1",
		SelectedModel:        "fast",
		Features:             events.Features{FeatureSchemaVersion: 1},
		FeatureSchemaVersion: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func insertLedgerEvents(t *testing.T, store *persistence.PostgresStore, tenant string, count int, ts time.Time) {
	t.Helper()
	batch := make([]events.Event, 0, count)
	for i := 0; i < count; i++ {
		batch = append(batch, ledgerEvent(t, tenant, ts, ""))
	}
	if err := store.InsertEvents(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
}

func newLedgerSigner(t *testing.T) (ledger.Signer, *ledger.Keyring) {
	t.Helper()
	signer, err := ledger.GenerateSigner("")
	if err != nil {
		t.Fatal(err)
	}
	kr := ledger.NewKeyring()
	if err := kr.AddSigner(signer); err != nil {
		t.Fatal(err)
	}
	return signer, kr
}

func replicaExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SET session_replication_role = 'replica'`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `SET session_replication_role = 'origin'`); err != nil {
		t.Fatal(err)
	}
}

func rehashTenant(t *testing.T, pool *pgxpool.Pool, tenant string) {
	t.Helper()
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SET session_replication_role = 'replica'`); err != nil {
		t.Fatal(err)
	}
	rows, err := conn.Query(ctx, `SELECT seq, payload FROM audit_ledger WHERE tenant_id = $1 ORDER BY seq ASC`, tenant)
	if err != nil {
		t.Fatal(err)
	}
	type rowData struct {
		seq     int64
		payload string
	}
	var rowsData []rowData
	for rows.Next() {
		var r rowData
		if err := rows.Scan(&r.seq, &r.payload); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		rowsData = append(rowsData, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	prev := ledger.GenesisHash
	for _, r := range rowsData {
		hash := ledger.EntryHash(prev, []byte(r.payload))
		if _, err := conn.Exec(ctx, `UPDATE audit_ledger SET prev_hash = $1, entry_hash = $2 WHERE tenant_id = $3 AND seq = $4`,
			prev, hash, tenant, r.seq); err != nil {
			t.Fatal(err)
		}
		prev = hash
	}
	if _, err := conn.Exec(ctx, `SET session_replication_role = 'origin'`); err != nil {
		t.Fatal(err)
	}
}

func verifyTenant(t *testing.T, store *persistence.PostgresStore, tenant, anchorFile string, kr *ledger.Keyring) integrity.TenantResult {
	t.Helper()
	report, err := integrity.Verify(context.Background(), store, integrity.VerifyOptions{
		Tenant: tenant, AnchorFile: anchorFile, Keyring: kr,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Tenants) != 1 {
		t.Fatalf("tenant results = %d", len(report.Tenants))
	}
	return report.Tenants[0]
}

func TestLedgerTamperSuite(t *testing.T) {
	cases := []struct {
		name       string
		tamper     func(t *testing.T, pool *pgxpool.Pool, store *persistence.PostgresStore, signer ledger.Signer, kr *ledger.Keyring, tenant string)
		useAnchor  bool
		wantSeq    int64
		wantReason string
	}{
		{
			name: "flip_one_byte_payload",
			tamper: func(t *testing.T, pool *pgxpool.Pool, store *persistence.PostgresStore, signer ledger.Signer, kr *ledger.Keyring, tenant string) {
				replicaExec(t, pool, `UPDATE audit_ledger SET payload = overlay(payload placing 'X' from 1 for 1) WHERE tenant_id = $1 AND seq = 4`, tenant)
			},
			wantSeq: 4, wantReason: "entry_hash_mismatch",
		},
		{
			name: "delete_middle_row",
			tamper: func(t *testing.T, pool *pgxpool.Pool, store *persistence.PostgresStore, signer ledger.Signer, kr *ledger.Keyring, tenant string) {
				replicaExec(t, pool, `DELETE FROM audit_ledger WHERE tenant_id = $1 AND seq = 4`, tenant)
			},
			wantSeq: 4, wantReason: "missing_seq",
		},
		{
			name: "delete_tail",
			tamper: func(t *testing.T, pool *pgxpool.Pool, store *persistence.PostgresStore, signer ledger.Signer, kr *ledger.Keyring, tenant string) {
				replicaExec(t, pool, `DELETE FROM audit_ledger WHERE tenant_id = $1 AND seq = 10`, tenant)
			},
			wantSeq: 10, wantReason: "truncated_tail",
		},
		{
			name: "swap_two_rows",
			tamper: func(t *testing.T, pool *pgxpool.Pool, store *persistence.PostgresStore, signer ledger.Signer, kr *ledger.Keyring, tenant string) {
				replicaExec(t, pool, `WITH x AS (
					SELECT seq, payload, entry_hash FROM audit_ledger WHERE tenant_id = $1 AND seq IN (5,6)
				)
				UPDATE audit_ledger l SET payload = o.payload, entry_hash = o.entry_hash
				FROM x o WHERE l.tenant_id = $1
				AND ((l.seq = 5 AND o.seq = 6) OR (l.seq = 6 AND o.seq = 5))`, tenant)
			},
			wantSeq: 5, wantReason: "entry_hash_mismatch",
		},
		{
			name: "forged_checkpoint_signature",
			tamper: func(t *testing.T, pool *pgxpool.Pool, store *persistence.PostgresStore, signer ledger.Signer, kr *ledger.Keyring, tenant string) {
				forged := base64.StdEncoding.EncodeToString(make([]byte, 64))
				replicaExec(t, pool, `UPDATE audit_checkpoints SET signature = $1 WHERE tenant_id = $2 AND kind = 'periodic'`, forged, tenant)
			},
			wantSeq: 10, wantReason: "invalid_checkpoint_signature",
		},
		{
			name: "rehash_chain_without_key",
			tamper: func(t *testing.T, pool *pgxpool.Pool, store *persistence.PostgresStore, signer ledger.Signer, kr *ledger.Keyring, tenant string) {
				replicaExec(t, pool, `UPDATE audit_ledger SET payload = replace(payload, 'standard', 'standarc') WHERE tenant_id = $1 AND seq = 3`, tenant)
				rehashTenant(t, pool, tenant)
			},
			wantSeq: 10, wantReason: "checkpoint_head_mismatch",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool, dsn := openTestPG(t)
			ctx := context.Background()
			store, err := persistence.NewPostgresStore(dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			signer, kr := newLedgerSigner(t)
			tenant := "tenant-a"
			now := time.Now().UTC()
			insertLedgerEvents(t, store, tenant, 10, now)
			if _, err := store.CreateCheckpoint(ctx, signer, tenant, ledger.KindPeriodic, now); err != nil {
				t.Fatal(err)
			}
			if res := verifyTenant(t, store, tenant, "", kr); !res.Passed {
				t.Fatalf("clean verify failed: %+v", res)
			}
			tc.tamper(t, pool, store, signer, kr, tenant)
			res := verifyTenant(t, store, tenant, "", kr)
			if res.Passed {
				t.Fatalf("expected tamper failure, got pass: %+v", res)
			}
			if res.FirstBadSeq != tc.wantSeq || !strings.Contains(res.Reason, tc.wantReason) {
				t.Fatalf("tamper result = seq %d reason %q, want seq %d reason containing %q", res.FirstBadSeq, res.Reason, tc.wantSeq, tc.wantReason)
			}
		})
	}
}

func TestLedgerConcurrentWritersThreeReplicas(t *testing.T) {
	_, dsn := openTestPG(t)
	ctx := context.Background()
	const replicas = 3
	const perReplica = 15
	stores := make([]*persistence.PostgresStore, replicas)
	for i := range stores {
		store, err := persistence.NewPostgresStore(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		stores[i] = store
	}
	signer, kr := newLedgerSigner(t)
	tenant := "tenant-replicas"
	now := time.Now().UTC()
	var wg sync.WaitGroup
	errCh := make(chan error, replicas)
	for r := 0; r < replicas; r++ {
		wg.Add(1)
		go func(store *persistence.PostgresStore) {
			defer wg.Done()
			for i := 0; i < perReplica; i++ {
				ev := ledgerEvent(t, tenant, now, "")
				if err := store.InsertEvents(ctx, []events.Event{ev}); err != nil {
					errCh <- err
					return
				}
			}
		}(stores[r])
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if _, err := stores[0].CreateCheckpoint(ctx, signer, tenant, ledger.KindPeriodic, now); err != nil {
		t.Fatal(err)
	}
	report, err := integrity.Verify(ctx, stores[0], integrity.VerifyOptions{Tenant: tenant, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Tenants) != 1 || !report.Tenants[0].Passed {
		t.Fatalf("concurrent chain verify = %+v", report)
	}
	if report.Tenants[0].Entries != replicas*perReplica || report.Tenants[0].HeadSeq != replicas*perReplica {
		t.Fatalf("chain has gaps: %+v", report.Tenants[0])
	}
}

func TestLedgerHardeningRoleAndTriggers(t *testing.T) {
	pool, dsn := openTestPG(t)
	ctx := context.Background()
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	insertLedgerEvents(t, store, "tenant-a", 3, time.Now().UTC())
	if _, err := pool.Exec(ctx, `UPDATE audit_ledger SET payload = payload WHERE tenant_id = 'tenant-a' AND seq = 1`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("UPDATE trigger error = %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM audit_ledger WHERE tenant_id = 'tenant-a' AND seq = 1`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("DELETE trigger error = %v", err)
	}
	var canInsert, canUpdate, canDelete, canSelect bool
	if err := pool.QueryRow(ctx, `SELECT
		has_table_privilege('audit_writer', 'audit_ledger', 'INSERT'),
		has_table_privilege('audit_writer', 'audit_ledger', 'UPDATE'),
		has_table_privilege('audit_writer', 'audit_ledger', 'DELETE'),
		has_table_privilege('audit_writer', 'audit_ledger', 'SELECT')`).Scan(&canInsert, &canUpdate, &canDelete, &canSelect); err != nil {
		t.Fatal(err)
	}
	if !canInsert || !canSelect || canUpdate || canDelete {
		t.Fatalf("audit_writer privileges insert=%v select=%v update=%v delete=%v", canInsert, canSelect, canUpdate, canDelete)
	}
	if _, err := store.PurgeAuditLedger(ctx, "tenant-a", "tester"); err == nil || !strings.Contains(err.Error(), "retention") {
		t.Fatalf("purge without checkpoint error = %v", err)
	}
}

func TestLedgerRetentionPurgeAndVerify(t *testing.T) {
	pool, dsn := openTestPG(t)
	ctx := context.Background()
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	signer, kr := newLedgerSigner(t)
	sink := &ledger.MemoryAnchorSink{}
	tenant := "tenant-retention"
	now := time.Now().UTC()
	old := now.AddDate(0, 0, -400)
	if _, err := pool.Exec(ctx, `SELECT create_execution_event_partition(date_trunc('month', $1::timestamptz)::date)`, old); err != nil {
		t.Fatal(err)
	}
	insertLedgerEvents(t, store, tenant, 5, old)
	insertLedgerEvents(t, store, tenant, 3, now)

	if res := verifyTenant(t, store, tenant, "", kr); !res.Passed {
		t.Fatalf("pre-retention verify failed: %+v", res)
	}
	cp, err := store.CreateRetentionCheckpoint(ctx, signer, sink, tenant, 365, now)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Kind != ledger.KindRetention || cp.Seq != 5 {
		t.Fatalf("retention checkpoint = %+v", cp)
	}
	if len(sink.Retentions) != 1 || sink.Retentions[0].Seq != 5 {
		t.Fatalf("retention checkpoint not written to anchor sink: %+v", sink.Retentions)
	}
	if res := verifyTenant(t, store, tenant, "", kr); !res.Passed {
		t.Fatalf("post-checkpoint verify failed: %+v", res)
	}
	deleted, err := store.PurgeAuditLedger(ctx, tenant, "retention-test")
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 5 {
		t.Fatalf("purged rows = %d, want 5", deleted)
	}
	if res := verifyTenant(t, store, tenant, "", kr); !res.Passed {
		t.Fatalf("post-purge verify failed: %+v", res)
	}
	var eventType, adminScope string
	if err := pool.QueryRow(ctx, `SELECT event_type, payload::jsonb->'admin'->>'scope'
		FROM audit_ledger WHERE tenant_id = $1 ORDER BY seq DESC LIMIT 1`, tenant).Scan(&eventType, &adminScope); err != nil {
		t.Fatal(err)
	}
	if eventType != events.EventTypeAdminRetention || adminScope != "audit_ledger" {
		t.Fatalf("retention event type=%q scope=%q", eventType, adminScope)
	}

	replicaExec(t, pool, `UPDATE audit_ledger SET payload = overlay(payload placing 'X' from 1 for 1) WHERE tenant_id = $1 AND seq = 7`, tenant)
	res := verifyTenant(t, store, tenant, "", kr)
	if res.Passed || res.FirstBadSeq != 7 || !strings.Contains(res.Reason, "entry_hash_mismatch") {
		t.Fatalf("post-retention tamper result = %+v", res)
	}
}

func TestLedgerAnchorForgeryWithSuperuserAndKey(t *testing.T) {
	pool, dsn := openTestPG(t)
	ctx := context.Background()
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	signer, kr := newLedgerSigner(t)
	anchorPath := t.TempDir() + "/anchors.jsonl"
	sink, err := ledger.NewFileAnchorSink(anchorPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	now := time.Now().UTC()
	insertLedgerEvents(t, store, "tenant-a", 4, now)
	insertLedgerEvents(t, store, "tenant-b", 3, now)
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		if _, err := store.CreateCheckpoint(ctx, signer, tenant, ledger.KindPeriodic, now); err != nil {
			t.Fatal(err)
		}
	}
	rec, err := store.CreateAnchor(ctx, signer, sink, now)
	if err != nil {
		t.Fatal(err)
	}
	if rec.AnchorSeq != 1 || rec.TenantCount != 2 {
		t.Fatalf("anchor = %+v", rec)
	}
	report, err := integrity.Verify(ctx, store, integrity.VerifyOptions{AnchorFile: anchorPath, Keyring: kr})
	if err != nil || !report.Passed {
		t.Fatalf("clean anchored verify = %+v err=%v", report, err)
	}

	// Attacker holds DB superuser access and the signing key: rewrite tenant-a
	// history, rehash the chain, re-sign checkpoints, and re-anchor in the DB.
	replicaExec(t, pool, `UPDATE audit_ledger SET payload = replace(payload, 'standard', 'standarc') WHERE tenant_id = 'tenant-a' AND seq = 2`)
	rehashTenant(t, pool, "tenant-a")
	replicaExec(t, pool, `DELETE FROM audit_checkpoints WHERE tenant_id = 'tenant-a'`)
	replicaExec(t, pool, `DELETE FROM audit_anchor_leaves`)
	replicaExec(t, pool, `DELETE FROM audit_anchors`)
	tailSeq, tailHash, _, err := store.LatestLedgerTail(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	forgedCP, err := ledger.SignCheckpoint(signer, ledger.Checkpoint{
		TenantID: "tenant-a", Seq: tailSeq, HeadHash: tailHash, Timestamp: now, Kind: ledger.KindPeriodic,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.InsertCheckpoint(ctx, forgedCP); err != nil {
		t.Fatal(err)
	}
	attackerSink := &ledger.MemoryAnchorSink{}
	if _, err := store.CreateAnchor(ctx, signer, attackerSink, now); err != nil {
		t.Fatal(err)
	}

	// Without the external anchor the rewritten history looks internally valid.
	unachored, err := integrity.Verify(ctx, store, integrity.VerifyOptions{Tenant: "tenant-a", Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	if !unachored.Passed {
		t.Fatalf("expected DB-only rewrite to pass without anchor: %+v", unachored)
	}
	anchored, err := integrity.Verify(ctx, store, integrity.VerifyOptions{Tenant: "tenant-a", AnchorFile: anchorPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	if anchored.Passed {
		t.Fatalf("anchored verify passed after rewrite: %+v", anchored)
	}
	if anchored.Tenants[0].FirstBadSeq == 0 {
		t.Fatalf("expected anchor failure location, got %+v", anchored.Tenants[0])
	}

	// Anchor file tampering is detected by its own signatures.
	data, err := ledger.ParseAnchorFile(anchorPath)
	if err != nil {
		t.Fatal(err)
	}
	data.Anchors[0].Root = strings.Repeat("f", 64)
	if err := ledger.VerifyAnchorFile(data, kr); err == nil {
		t.Fatal("tampered anchor file passed signature verification")
	}
	badPath := t.TempDir() + "/bad-anchors.jsonl"
	if err := writeAnchorFileForTest(badPath, data); err != nil {
		t.Fatal(err)
	}
	tampered, err := integrity.Verify(ctx, store, integrity.VerifyOptions{Tenant: "tenant-a", AnchorFile: badPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	if tampered.Passed || tampered.AnchorError == "" {
		t.Fatalf("tampered anchor file verify = %+v", tampered)
	}
}

func writeAnchorFileForTest(path string, data *ledger.AnchorFileData) error {
	var b strings.Builder
	for _, rec := range data.Anchors {
		raw, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	for _, cp := range data.RetentionCheckpoints {
		raw, err := json.Marshal(cp)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}
