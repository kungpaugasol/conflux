package semantic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
)

// PostgresOptions configures the pgxpool-backed semantic store.
type PostgresOptions struct {
	DSN         string
	PoolSize    int
	OpTimeout   time.Duration
	DialTimeout time.Duration
}

// PostgresStore stores semantic entries in Postgres with pgvector.
type PostgresStore struct {
	pool      *pgxpool.Pool
	opTimeout time.Duration
	iterative atomic.Int32
}

// NewPostgresStore builds a lazy pgx pool. It does not connect or ping, so the
// gateway can start and serve while Postgres is down.
func NewPostgresStore(opts PostgresOptions) (*PostgresStore, error) {
	if strings.TrimSpace(opts.DSN) == "" {
		return nil, fmt.Errorf("semantic: postgres DSN must not be empty")
	}
	poolCfg, err := pgxpool.ParseConfig(opts.DSN)
	if err != nil {
		return nil, fmt.Errorf("semantic: parse postgres DSN: %w", err)
	}
	if opts.PoolSize > 0 {
		poolCfg.MaxConns = int32(opts.PoolSize)
	}
	if opts.OpTimeout <= 0 {
		opts.OpTimeout = 50 * time.Millisecond
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = opts.OpTimeout
	}
	if poolCfg.ConnConfig.ConnectTimeout == 0 || poolCfg.ConnConfig.ConnectTimeout > opts.DialTimeout {
		poolCfg.ConnConfig.ConnectTimeout = opts.DialTimeout
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), poolCfg)
	if err != nil {
		return nil, fmt.Errorf("semantic: create postgres pool: %w", err)
	}
	return &PostgresStore{pool: pool, opTimeout: opts.OpTimeout}, nil
}

func (s *PostgresStore) opContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, s.opTimeout)
}

// Lookup returns the nearest matching entry within the threshold.
func (s *PostgresStore) Lookup(parent context.Context, query Query) (*Match, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("semantic: postgres store unavailable")
	}
	if err := validateEmbedding(query.Embedding); err != nil {
		return nil, err
	}
	if query.Threshold <= 0 || query.Threshold > 1 {
		return nil, fmt.Errorf("semantic: invalid threshold %v", query.Threshold)
	}
	ctx, cancel := s.opContext(parent)
	defer cancel()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setTenant(ctx, tx, query.TenantID); err != nil {
		return nil, err
	}
	if err := s.ensureIterativeScan(ctx, tx); err != nil {
		return nil, err
	}
	literal, err := vectorLiteral(query.Embedding)
	if err != nil {
		return nil, err
	}
	maxDistance := 1.0 - query.Threshold
	const sql = `
SELECT id, response_blob, embedding <=> $1::vector AS distance
FROM semantic_cache_entries
WHERE tenant_id = $2
  AND cache_epoch = $3
  AND partition_hash = $4
  AND embedding_model_version = $5
  AND expires_at > now()
  AND embedding <=> $1::vector <= $6
ORDER BY embedding <=> $1::vector
LIMIT 1`
	var (
		id       int64
		blob     []byte
		distance float64
	)
	err = tx.QueryRow(ctx, sql,
		literal, query.TenantID, query.CacheEpoch, query.PartitionHash,
		query.EmbeddingModelVersion, maxDistance,
	).Scan(&id, &blob, &distance)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrMiss
	}
	if err != nil {
		return nil, err
	}
	entry, err := exactcache.DecodeEntry(blob)
	if err != nil {
		return nil, fmt.Errorf("semantic: decode response blob: %w", err)
	}
	similarity := 1.0 - distance
	if similarity < query.Threshold {
		return nil, ErrMiss
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &Match{ID: id, Entry: entry, Distance: distance, Similarity: similarity}, nil
}

// Insert adds a semantic cache entry.
func (s *PostgresStore) Insert(parent context.Context, input InsertInput) error {
	if s == nil || s.pool == nil {
		return errors.New("semantic: postgres store unavailable")
	}
	if err := validateEmbedding(input.Embedding); err != nil {
		return err
	}
	if len(input.ResponseBlob) == 0 {
		return errors.New("semantic: response blob must not be empty")
	}
	if input.TenantID == "" || input.CacheEpoch == "" || input.PartitionHash == "" ||
		input.EmbeddingModelVersion == "" || input.ServedModel == "" {
		return errors.New("semantic: incomplete insert input")
	}
	ctx, cancel := s.opContext(parent)
	defer cancel()
	literal, err := vectorLiteral(input.Embedding)
	if err != nil {
		return err
	}
	usage, err := json.Marshal(input.Usage)
	if err != nil {
		return err
	}
	createdAt := input.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setTenant(ctx, tx, input.TenantID); err != nil {
		return err
	}
	const sql = `
INSERT INTO semantic_cache_entries (
    tenant_id, cache_epoch, partition_hash, embedding,
    embedding_model_name, embedding_model_version, served_model,
    response_blob, usage, created_at, expires_at
) VALUES (
    $1, $2, $3, $4::vector,
    $5, $6, $7,
    $8, $9::jsonb, $10, $11
)`
	if _, err := tx.Exec(ctx, sql,
		input.TenantID, input.CacheEpoch, input.PartitionHash, literal,
		input.EmbeddingModelName, input.EmbeddingModelVersion, input.ServedModel,
		input.ResponseBlob, string(usage), createdAt, input.ExpiresAt,
	); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// IncrementHit increments the best-effort hit counter for a row.
func (s *PostgresStore) IncrementHit(parent context.Context, tenantID string, id int64) error {
	if s == nil || s.pool == nil {
		return errors.New("semantic: postgres store unavailable")
	}
	ctx, cancel := s.opContext(parent)
	defer cancel()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setTenant(ctx, tx, tenantID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE semantic_cache_entries SET hit_count = hit_count + 1 WHERE id = $1 AND tenant_id = $2`, id, tenantID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Close closes the underlying pool.
func (s *PostgresStore) Close() {
	if s == nil || s.pool == nil {
		return
	}
	s.pool.Close()
}

// Pool exposes the underlying pool for the minimal migration runner and tests.
func (s *PostgresStore) Pool() *pgxpool.Pool {
	if s == nil {
		return nil
	}
	return s.pool
}

func setTenant(ctx context.Context, tx pgx.Tx, tenantID string) error {
	if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tenantID); err != nil {
		return err
	}
	return nil
}

func (s *PostgresStore) ensureIterativeScan(ctx context.Context, tx pgx.Tx) error {
	state := s.iterative.Load()
	if state == 0 {
		var version string
		err := tx.QueryRow(ctx, `SELECT extversion FROM pg_extension WHERE extname = 'vector'`).Scan(&version)
		if err != nil {
			return err
		}
		if pgvectorAtLeast(version, 0, 8) {
			s.iterative.Store(2)
		} else {
			s.iterative.Store(1)
		}
		state = s.iterative.Load()
	}
	if state == 2 {
		if _, err := tx.Exec(ctx, `SELECT set_config('hnsw.iterative_scan', 'relaxed_order', true)`); err != nil {
			return err
		}
	}
	return nil
}

func pgvectorAtLeast(version string, wantMajor, wantMinor int) bool {
	parts := strings.Split(strings.TrimSpace(strings.TrimPrefix(version, "v")), ".")
	if len(parts) < 2 {
		return false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return false
	}
	if major != wantMajor {
		return major > wantMajor
	}
	return minor >= wantMinor
}

func validateEmbedding(values []float32) error {
	if len(values) != EmbeddingDim {
		return fmt.Errorf("semantic: embedding dimension %d must equal %d", len(values), EmbeddingDim)
	}
	for i, value := range values {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return fmt.Errorf("semantic: embedding[%d] is not finite", i)
		}
	}
	return nil
}

func vectorLiteral(values []float32) (string, error) {
	if err := validateEmbedding(values); err != nil {
		return "", err
	}
	var b strings.Builder
	b.Grow(len(values) * 8)
	b.WriteByte('[')
	for i, value := range values {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(value), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String(), nil
}

// DeleteExpiredOrStale removes up to limit rows for tenantID that are expired
// or whose cache epoch no longer matches the current base epoch. It is used by
// the bounded background GC.
func (s *PostgresStore) DeleteExpiredOrStale(parent context.Context, tenantID, currentEpoch string, now time.Time, limit int) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("semantic: postgres store unavailable")
	}
	if strings.TrimSpace(tenantID) == "" {
		return 0, errors.New("semantic: tenant id required")
	}
	if limit <= 0 {
		limit = 500
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ctx, cancel := s.opContext(parent)
	defer cancel()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setTenant(ctx, tx, tenantID); err != nil {
		return 0, err
	}
	const sql = `
WITH victims AS (
    SELECT id
    FROM semantic_cache_entries
    WHERE tenant_id = $1
      AND (expires_at <= $3 OR split_part(cache_epoch, '|', 1) <> $2)
    ORDER BY id
    LIMIT $4
)
DELETE FROM semantic_cache_entries
WHERE id IN (SELECT id FROM victims)`
	tag, err := tx.Exec(ctx, sql, tenantID, currentEpoch, now, limit)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
