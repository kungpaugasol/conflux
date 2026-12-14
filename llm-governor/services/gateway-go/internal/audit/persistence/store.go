// Package persistence implements durable Postgres persistence for Phase 7
// execution events, usage/routing projections, config snapshots, and
// partition/retention management.
package persistence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

// PostgresStore persists events and config snapshots in Postgres.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore builds a lazy pgx pool without connecting, so the gateway
// can start while Postgres is down.
func NewPostgresStore(dsn string) (*PostgresStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("audit: postgres DSN must not be empty")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		return nil, fmt.Errorf("audit: create postgres pool: %w", err)
	}
	return &PostgresStore{pool: pool}, nil
}

// Pool exposes the underlying pgx pool for partition/retention helpers.
func (s *PostgresStore) Pool() *pgxpool.Pool {
	if s == nil {
		return nil
	}
	return s.pool
}

// Close closes the Postgres pool.
func (s *PostgresStore) Close() {
	if s == nil || s.pool == nil {
		return
	}
	s.pool.Close()
}

// InsertEvents batch-inserts events into execution_events with idempotent
// conflict handling, and projects usage/routing rows into their tables.
func (s *PostgresStore) InsertEvents(ctx context.Context, batch []events.Event) error {
	if s == nil || s.pool == nil {
		return errors.New("audit: postgres store unavailable")
	}
	if len(batch) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := insertExecutionEvents(ctx, tx, batch); err != nil {
		return err
	}
	if err := insertUsageRecords(ctx, tx, batch); err != nil {
		return err
	}
	if err := insertRoutingHistory(ctx, tx, batch); err != nil {
		return err
	}
	if err := appendLedger(ctx, tx, batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func insertExecutionEvents(ctx context.Context, tx pgx.Tx, batch []events.Event) error {
	const cols = 16
	placeholders := make([]string, 0, len(batch))
	args := make([]any, 0, len(batch)*cols)
	for i, ev := range batch {
		base := i * cols
		placeholders = append(placeholders, fmt.Sprintf("($%d::uuid,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d::jsonb,$%d,$%d,$%d,$%d::jsonb)",
			base+1, base+2, base+3, base+4, base+5, base+6, base+7, base+8, base+9, base+10,
			base+11, base+12, base+13, base+14, base+15, base+16))
		payload, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("audit: encode event %s: %w", ev.EventID, err)
		}
		features, err := json.Marshal(ev.Features)
		if err != nil {
			return fmt.Errorf("audit: encode features %s: %w", ev.EventID, err)
		}
		args = append(args,
			ev.EventID, ev.EventSchemaVersion, nullable(ev.RequestID), ev.TenantID, ev.KeyID,
			ev.Timestamp.UTC(), ev.EventType, events.Classify(ev.EventType),
			ev.RequestedModel, ev.SelectedProvider, ev.SelectedModel,
			string(features), ev.QualityScore, ev.QualitySource, ev.QualityEvalVersion, string(payload),
		)
	}
	sql := "INSERT INTO execution_events (event_id,event_schema_version,request_id,tenant_id,key_id,ts,event_type,event_class,requested_model,selected_provider,selected_model,features,quality_score,quality_source,quality_eval_version,payload) VALUES " +
		strings.Join(placeholders, ",") + " ON CONFLICT (event_id, ts) DO NOTHING"
	_, err := tx.Exec(ctx, sql, args...)
	return err
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func insertUsageRecords(ctx context.Context, tx pgx.Tx, batch []events.Event) error {
	var evs []events.Event
	for _, ev := range batch {
		if ev.EventType == events.EventTypeUsage || ev.EventType == "policy.decision" {
			if ev.EventType == events.EventTypeUsage || ev.ActualUsage.PromptTokens > 0 || ev.ActualUsage.CompletionTokens > 0 || ev.ActualUsage.CostMicros > 0 || ev.SettledCostMicros > 0 {
				evs = append(evs, ev)
			}
		}
	}
	if len(evs) == 0 {
		return nil
	}
	// Keep usage_records deduplicated per request settle event_id.
	for _, ev := range evs {
		raw, _ := json.Marshal(ev)
		_, err := tx.Exec(ctx, `INSERT INTO usage_records (
			event_id, request_id, tenant_id, key_id, ts, requested_model, selected_provider, selected_model,
			prompt_tokens, completion_tokens, estimated_cost_micros, actual_cost_micros,
			reserved_cost_micros, settled_cost_micros, saved_cost_micros, policy_version, pricing_version,
			cache_outcome, provider_status, error_kind, retries,
			latency_total_micros, latency_time_to_first_token_micros, latency_provider_micros, raw
		) VALUES ($1::uuid,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25::jsonb)
		ON CONFLICT DO NOTHING`,
			ev.EventID, nullable(ev.RequestID), ev.TenantID, ev.KeyID, ev.Timestamp.UTC(),
			ev.RequestedModel, ev.SelectedProvider, ev.SelectedModel,
			ev.ActualUsage.PromptTokens, ev.ActualUsage.CompletionTokens,
			ev.EstimatedUsage.CostMicros, ev.ActualUsage.CostMicros,
			ev.ReservedCostMicros, ev.SettledCostMicros, ev.SavedCostMicros,
			ev.Versions.PolicyVersion, ev.Versions.PricingVersion,
			ev.CacheOutcome.Outcome, ev.ProviderOutcome.Status, ev.ProviderOutcome.ErrorKind, ev.ProviderOutcome.Retries,
			ev.Latency.TotalMicros, ev.Latency.TimeToFirstTokenMicros, ev.Latency.ProviderMicros, string(raw),
		)
		if err != nil {
			return err
		}
	}
	return nil
}

func insertRoutingHistory(ctx context.Context, tx pgx.Tx, batch []events.Event) error {
	for _, ev := range batch {
		if ev.EventType != events.EventTypeRoutingDecision || ev.RoutingInputs == nil {
			continue
		}
		ri := ev.RoutingInputs
		fallback, _ := json.Marshal(ev.RoutingDecision.FallbackChain)
		routingInputs, _ := json.Marshal(ri)
		features, _ := json.Marshal(ev.Features)
		_, err := tx.Exec(ctx, `INSERT INTO routing_history (
			event_id, request_id, tenant_id, ts, requested_model, selected_provider, selected_model,
			strategy, reason, fallback_chain, advisor_used, advisor_model_version, confidence,
			ml_eligible, policy_version, pricing_version, feature_schema_version,
			router_config_version, policy_config_sha256, pricing_config_sha256,
			routing_inputs, features, quality_score, quality_source, quality_eval_version
		) VALUES ($1::uuid,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21::jsonb,$22::jsonb,$23,$24,$25)
		ON CONFLICT DO NOTHING`,
			ev.EventID, nullable(ev.RequestID), ev.TenantID, ev.Timestamp.UTC(),
			ri.RequestedModel, ev.SelectedProvider, ev.SelectedModel,
			ev.RoutingDecision.Strategy, ev.RoutingDecision.Reason, string(fallback),
			ev.RoutingDecision.AdvisorUsed, ev.RoutingDecision.AdvisorModelVersion, ev.RoutingDecision.Confidence,
			ri.MLEligible, ri.PolicyVersion, ri.PricingVersion, ri.FeatureSchemaVersion,
			ri.RouterConfigVersion, ri.PolicyConfigSHA256, ri.PricingConfigSHA256,
			string(routingInputs), string(features), ev.QualityScore, ev.QualitySource, ev.QualityEvalVersion,
		)
		if err != nil {
			return err
		}
	}
	return nil
}

// SnapshotConfig stores a content-addressed config snapshot if absent.
func (s *PostgresStore) SnapshotConfig(ctx context.Context, kind string, body []byte) (string, error) {
	if s == nil || s.pool == nil {
		return "", errors.New("audit: postgres store unavailable")
	}
	if strings.TrimSpace(kind) == "" {
		return "", fmt.Errorf("audit: config snapshot kind is required")
	}
	if len(body) == 0 {
		return "", fmt.Errorf("audit: config snapshot body is empty")
	}
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	_, err := s.pool.Exec(ctx, `INSERT INTO config_snapshots (sha256, kind, body)
		VALUES ($1, $2, $3) ON CONFLICT (sha256) DO NOTHING`, digest, kind, string(body))
	if err != nil {
		return "", err
	}
	return digest, nil
}

// SnapshotConfigFiles snapshots only the policy and pricing config bodies.
// The tenants/keys file and any secret material are never snapshotted.
func (s *PostgresStore) SnapshotConfigFiles(ctx context.Context, policyPath, pricingPath string) error {
	if s == nil || s.pool == nil {
		return errors.New("audit: postgres store unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if strings.TrimSpace(policyPath) != "" {
		body, err := os.ReadFile(policyPath)
		if err != nil {
			return fmt.Errorf("audit: read policy config for snapshot: %w", err)
		}
		if _, err := s.SnapshotConfig(ctx, "policy", body); err != nil {
			return err
		}
	}
	if strings.TrimSpace(pricingPath) != "" {
		body, err := os.ReadFile(pricingPath)
		if err != nil {
			return fmt.Errorf("audit: read pricing config for snapshot: %w", err)
		}
		if _, err := s.SnapshotConfig(ctx, "pricing", body); err != nil {
			return err
		}
	}
	return nil
}
