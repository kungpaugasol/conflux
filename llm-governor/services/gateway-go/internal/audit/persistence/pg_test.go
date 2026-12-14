package persistence_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/ledger"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

const defaultAuditTestDSN = "postgres://conflux:conflux@127.0.0.1:5432/conflux?sslmode=disable"

var auditDBSeq atomic.Uint64

func auditTestDSN() string {
	if v := os.Getenv("AUDIT_TEST_POSTGRES_DSN"); v != "" {
		return v
	}
	if v := os.Getenv("SEMANTIC_TEST_POSTGRES_DSN"); v != "" {
		return v
	}
	return defaultAuditTestDSN
}

func auditMigrationsDir(t testing.TB) string {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "..", "..", "database", "migrations")
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	return abs
}

func maybeOpenTestPG(t testing.TB) (*pgxpool.Pool, string, func()) {
	t.Helper()
	ctx := context.Background()
	dsn := auditTestDSN()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, "", func() {}
	}
	pingCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	err = admin.Ping(pingCtx)
	cancel()
	if err != nil {
		admin.Close()
		return nil, "", func() {}
	}
	dbName := fmt.Sprintf("audit_phase7_%d_%d", os.Getpid(), auditDBSeq.Add(1))
	if _, err := admin.Exec(ctx, `DROP DATABASE IF EXISTS `+quoteIdent(dbName)+` WITH (FORCE)`); err != nil {
		admin.Close()
		return nil, "", func() {}
	}
	if _, err := admin.Exec(ctx, `CREATE DATABASE `+quoteIdent(dbName)); err != nil {
		admin.Close()
		return nil, "", func() {}
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		admin.Close()
		return nil, "", func() {}
	}
	cfg.ConnConfig.Database = dbName
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		_, _ = admin.Exec(context.Background(), `DROP DATABASE IF EXISTS `+quoteIdent(dbName)+` WITH (FORCE)`)
		admin.Close()
		return nil, "", func() {}
	}
	if err := semantic.ApplyMigrations(ctx, pool, auditMigrationsDir(t)); err != nil {
		pool.Close()
		_, _ = admin.Exec(context.Background(), `DROP DATABASE IF EXISTS `+quoteIdent(dbName)+` WITH (FORCE)`)
		admin.Close()
		return nil, "", func() {}
	}
	dbDSN := withDB(dsn, dbName)
	cleanup := func() {
		pool.Close()
		_, _ = admin.Exec(context.Background(), `DROP DATABASE IF EXISTS `+quoteIdent(dbName)+` WITH (FORCE)`)
		admin.Close()
	}
	return pool, dbDSN, cleanup
}

func openTestPG(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()
	pool, dsn, cleanup := maybeOpenTestPG(t)
	if pool == nil {
		t.Skipf("postgres unavailable at %s", auditTestDSN())
	}
	t.Cleanup(cleanup)
	return pool, dsn
}

func quoteIdent(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

func withDB(dsn, dbName string) string {
	idx := strings.LastIndex(dsn, "/")
	if idx < 0 {
		return dsn
	}
	rest := dsn[idx+1:]
	query := ""
	if q := strings.Index(rest, "?"); q >= 0 {
		query = rest[q:]
	}
	return dsn[:idx+1] + dbName + query
}

func routingEventFixture(t *testing.T, id, requestID string, ts time.Time) events.Event {
	t.Helper()
	ev, err := events.NewEvent(events.Event{
		EventSchemaVersion: events.EventSchemaVersion,
		EventID:            id,
		RequestID:          requestID,
		TenantID:           "tenant-a",
		Timestamp:          ts,
		EventType:          events.EventTypeRoutingDecision,
		RequestedModel:     "standard",
		SelectedProvider:   "p1",
		SelectedModel:      "fast",
		RoutingDecision: events.RoutingDecisionSummary{
			Strategy: "static", Reason: "static_map", FallbackChain: []string{"cheap"},
		},
		RoutingInputs: &events.RoutingInputs{
			RequestedModel: "standard", MLEligible: false,
			Candidates:    []events.RoutingCandidate{{Provider: "p1", Model: "fast", EstCostMicros: 50, BreakerState: "closed"}},
			Features:      events.Features{FeatureSchemaVersion: 1, PromptTokensLowerBound: 5, PromptTokensUpperBound: 5, CompletionTokensLowerBound: 5, CompletionTokensUpperBound: 5, MessageCount: 1},
			PolicyVersion: "policy-v1", PricingVersion: "pricing-v1", FeatureSchemaVersion: 1,
			RouterConfigVersion: "router-v1", PolicyConfigSHA256: strings.Repeat("a", 64), PricingConfigSHA256: strings.Repeat("b", 64),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func usageEventFixture(t *testing.T, id, requestID string, ts time.Time) events.Event {
	t.Helper()
	ev, err := events.NewEvent(events.Event{
		EventSchemaVersion:   events.EventSchemaVersion,
		EventID:              id,
		RequestID:            requestID,
		TenantID:             "tenant-a",
		Timestamp:            ts,
		EventType:            events.EventTypeUsage,
		RequestedModel:       "standard",
		SelectedProvider:     "p1",
		SelectedModel:        "fast",
		ActualUsage:          events.Usage{PromptTokens: 10, CompletionTokens: 5, CostMicros: 42},
		SettledCostMicros:    42,
		CacheOutcome:         events.CacheOutcome{Outcome: events.CacheExact},
		ProviderOutcome:      events.ProviderOutcome{Status: 200, Retries: 1},
		Latency:              events.Latency{TotalMicros: 900, TimeToFirstTokenMicros: 100, ProviderMicros: 700},
		Versions:             events.Versions{PolicyVersion: "policy-v1", PricingVersion: "pricing-v1", FeatureSchemaVersion: 1, GatewayBuild: "test"},
		FeatureSchemaVersion: 1,
		Features:             events.Features{FeatureSchemaVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestMigrationsProjectionsAndViews(t *testing.T) {
	pool, dsn := openTestPG(t)
	ctx := context.Background()
	// Idempotent re-apply.
	if err := semantic.ApplyMigrations(ctx, pool, auditMigrationsDir(t)); err != nil {
		t.Fatal(err)
	}
	for _, view := range []string{"routing_training_view", "tenant_spend_daily"} {
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, view).Scan(&exists); err != nil || !exists {
			t.Fatalf("view %s missing: exists=%v err=%v", view, exists, err)
		}
	}
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now().UTC()
	routing := routingEventFixture(t, "01900000-0000-7000-8000-000000000101", "req-pg-1", now)
	usage := usageEventFixture(t, "01900000-0000-7000-8000-000000000102", "req-pg-1", now)
	if err := store.InsertEvents(ctx, []events.Event{routing, usage}); err != nil {
		t.Fatal(err)
	}
	// Replay must be idempotent.
	if err := store.InsertEvents(ctx, []events.Event{routing, usage}); err != nil {
		t.Fatal(err)
	}
	var execCount, usageCount, routingCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM execution_events`).Scan(&execCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM usage_records`).Scan(&usageCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM routing_history`).Scan(&routingCount); err != nil {
		t.Fatal(err)
	}
	if execCount != 2 || usageCount != 1 || routingCount != 1 {
		t.Fatalf("counts exec=%d usage=%d routing=%d", execCount, usageCount, routingCount)
	}
	var chosen string
	var quality *float64
	if err := pool.QueryRow(ctx, `SELECT chosen_model, quality_score FROM routing_training_view WHERE request_id = $1`, "req-pg-1").Scan(&chosen, &quality); err != nil {
		t.Fatal(err)
	}
	if chosen != "fast" || quality != nil {
		t.Fatalf("training view chosen=%q quality=%v", chosen, quality)
	}
	var total int64
	if err := pool.QueryRow(ctx, `SELECT actual_cost_micros FROM tenant_spend_daily WHERE tenant_id = 'tenant-a'`).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != 42 {
		t.Fatalf("tenant_spend_daily = %d, want 42", total)
	}
}

func TestRetentionDropsExpiredPartitionRetainsCurrentAndEmitsEvent(t *testing.T) {
	pool, dsn := openTestPG(t)
	ctx := context.Background()
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now().UTC()
	current := usageEventFixture(t, "01900000-0000-7000-8000-000000000201", "req-current", now)
	if err := store.InsertEvents(ctx, []events.Event{current}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `SELECT create_execution_event_partition('2020-01-01'::date)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO execution_events (
		event_id, event_schema_version, tenant_id, ts, event_type, event_class, payload
	) VALUES ('01900000-0000-7000-8000-000000000202'::uuid, 1, 'tenant-old', '2020-01-05T00:00:00Z', 'telemetry.metric', 'telemetry', '{}'::jsonb)`); err != nil {
		t.Fatal(err)
	}
	pm, err := persistence.NewPartitionManager(pool, persistence.PartitionManagerOptions{
		EventRetentionDays: 90, AuditRetentionDays: 365, Actor: "retention-test",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := pm.EnsureUpcoming(ctx, now); err != nil {
		t.Fatal(err)
	}
	dropped, err := pm.DropExpired(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dropped < 1 {
		t.Fatalf("dropped rows = %d, want >=1", dropped)
	}
	var oldExists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('execution_events_2020_01') IS NOT NULL`).Scan(&oldExists); err != nil {
		t.Fatal(err)
	}
	if oldExists {
		t.Fatal("expired partition was not dropped")
	}
	var currentCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM execution_events WHERE tenant_id = 'tenant-a'`).Scan(&currentCount); err != nil {
		t.Fatal(err)
	}
	if currentCount < 1 {
		t.Fatal("current partition rows were dropped")
	}
	var payloadText string
	if err := pool.QueryRow(ctx, `SELECT payload::text FROM execution_events WHERE event_type = 'admin.retention' ORDER BY ts DESC LIMIT 1`).Scan(&payloadText); err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(payloadText), &payload); err != nil {
		t.Fatal(err)
	}
	if payload["actor"] != "retention-test" || payload["scope"] != "execution_events" || payload["rows_dropped"] == nil || payload["range_start"] == nil {
		t.Fatalf("admin.retention payload = %v", payload)
	}
	var class string
	if err := pool.QueryRow(ctx, `SELECT event_class FROM execution_events WHERE event_type = 'admin.retention' LIMIT 1`).Scan(&class); err != nil {
		t.Fatal(err)
	}
	if class != "audit" {
		t.Fatalf("admin.retention class = %q", class)
	}
}

func TestConfigSnapshotsNoSecretsOrKeyHashes(t *testing.T) {
	pool, dsn := openTestPG(t)
	ctx := context.Background()
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	dir := t.TempDir()
	policyPath := filepath.Join(dir, "policy.json")
	pricingPath := filepath.Join(dir, "pricing.json")
	tenantsPath := filepath.Join(dir, "tenants.json")
	policyBody := `{"version":"policy-v1","strategy":"static"}`
	pricingBody := `{"version":"pricing-v1","models":{}}`
	tenantsBody := `{"version":"t1","tenants":[{"id":"t","key_sha256":"` + keyHash(testKey) + `"}]}`
	if err := os.WriteFile(policyPath, []byte(policyBody), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pricingPath, []byte(pricingBody), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tenantsPath, []byte(tenantsBody), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := store.SnapshotConfigFiles(ctx, policyPath, pricingPath); err != nil {
		t.Fatal(err)
	}
	if err := store.SnapshotConfigFiles(ctx, policyPath, pricingPath); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM config_snapshots`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("config_snapshots count = %d, want 2", count)
	}
	rows, err := pool.Query(ctx, `SELECT kind, body FROM config_snapshots ORDER BY kind`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	kinds := map[string]bool{}
	for rows.Next() {
		var kind, body string
		if err := rows.Scan(&kind, &body); err != nil {
			t.Fatal(err)
		}
		kinds[kind] = true
		for _, forbidden := range []string{keyHash(testKey), testKey, "tenants.json"} {
			if strings.Contains(body, forbidden) {
				t.Fatalf("snapshot %s contains forbidden secret material %q", kind, forbidden)
			}
		}
	}
	if !kinds["policy"] || !kinds["pricing"] {
		t.Fatalf("snapshot kinds = %v", kinds)
	}
}

func TestSentinelNotInDatabase(t *testing.T) {
	pool, dsn, cleanup := maybeOpenTestPG(t)
	if pool == nil {
		t.Skip("postgres unavailable")
	}
	defer cleanup()
	const promptSentinel = "SENTINEL_PROMPT_DB_3e7c"
	const responseSentinel = "SENTINEL_RESPONSE_DB_4d8f"
	h := newHarness(t, harnessOpts{content: responseSentinel})
	body := `{"model":"standard","messages":[{"role":"user","content":"` + promptSentinel + `"}],"max_tokens":16}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testKey)
	w := newCountWriter()
	h.handler.ServeHTTP(w, req)
	if w.status != http.StatusOK {
		t.Fatalf("status = %d body=%s", w.status, string(w.buf))
	}
	if err := h.sink.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	recs, err := events.ReadWALRecords(h.wal.Dir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	evs := make([]events.Event, 0, len(recs))
	for _, rec := range recs {
		if rec.Event.EventID != "" {
			evs = append(evs, rec.Event)
		}
	}
	if err := store.InsertEvents(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(context.Background(), `SELECT coalesce(payload::text,'') || coalesce(features::text,'') || coalesce(request_id,'') FROM execution_events
		UNION ALL SELECT coalesce(payload,'') FROM audit_ledger`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			t.Fatal(err)
		}
		for _, sentinel := range []string{promptSentinel, responseSentinel, testKey, "Authorization"} {
			if strings.Contains(text, sentinel) {
				t.Fatalf("sentinel %q leaked into database: %s", sentinel, text)
			}
		}
	}
	signer, err := ledger.GenerateSigner("")
	if err != nil {
		t.Fatal(err)
	}
	anchorPath := filepath.Join(t.TempDir(), "anchors.jsonl")
	anchorSink, err := ledger.NewFileAnchorSink(anchorPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateCheckpoint(context.Background(), signer, "tenant-a", ledger.KindPeriodic, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateAnchor(context.Background(), signer, anchorSink, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := anchorSink.Close(); err != nil {
		t.Fatal(err)
	}
	anchorRaw, err := os.ReadFile(anchorPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, sentinel := range []string{promptSentinel, responseSentinel, testKey, "Authorization"} {
		if strings.Contains(string(anchorRaw), sentinel) {
			t.Fatalf("sentinel %q leaked into anchor file", sentinel)
		}
	}
	_ = h.sink.Close()
}
