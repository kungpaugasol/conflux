package semantic

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
)

const (
	defaultRuntimeThreshold = 0.95
	defaultEmbedTimeout     = 23 * time.Millisecond
	defaultSearchTimeout    = 50 * time.Millisecond
	defaultRuntimeTTL       = 5 * time.Minute
)

// Options configures a semantic cache Runtime.
type Options struct {
	Store         Store
	Embedder      Embedder
	Threshold     float64
	EmbedTimeout  time.Duration
	SearchTimeout time.Duration
	DefaultTTL    time.Duration
	MaxEntryBytes int
	Workers       int
	QueueCapacity int
	Logger        *slog.Logger
	Now           func() time.Time
}

// Runtime owns embedding gating, vector lookups, and the bounded async
// populate/hit-counter worker.
type Runtime struct {
	store         Store
	embedder      Embedder
	threshold     float64
	embedTimeout  time.Duration
	searchTimeout time.Duration
	defaultTTL    time.Duration
	maxEntryBytes int
	queue         *populateQueue
	now           func() time.Time
}

// NewRuntime validates options and starts bounded background workers.
func NewRuntime(opts Options) (*Runtime, error) {
	if opts.Store == nil {
		return nil, fmt.Errorf("semantic: store must not be nil")
	}
	if opts.Threshold <= 0 || opts.Threshold > 1 {
		opts.Threshold = defaultRuntimeThreshold
	}
	if opts.EmbedTimeout <= 0 {
		opts.EmbedTimeout = defaultEmbedTimeout
	}
	if opts.SearchTimeout <= 0 {
		opts.SearchTimeout = defaultSearchTimeout
	}
	if opts.DefaultTTL <= 0 {
		opts.DefaultTTL = defaultRuntimeTTL
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	r := &Runtime{
		store:         opts.Store,
		embedder:      opts.Embedder,
		threshold:     opts.Threshold,
		embedTimeout:  opts.EmbedTimeout,
		searchTimeout: opts.SearchTimeout,
		defaultTTL:    opts.DefaultTTL,
		maxEntryBytes: opts.MaxEntryBytes,
		now:           opts.Now,
	}
	r.queue = newPopulateQueue(opts.Store, opts.Workers, opts.QueueCapacity, opts.SearchTimeout, opts.Logger)
	return r, nil
}

// DefaultThreshold returns the configured global cosine threshold.
func (r *Runtime) DefaultThreshold() float64 {
	if r == nil || r.threshold <= 0 {
		return defaultRuntimeThreshold
	}
	return r.threshold
}

// LookupInput contains the hard partition and final user text for a lookup.
type LookupInput struct {
	TenantID       string
	CacheEpoch     string
	RequestedModel string
	PartitionHash  string
	FinalUserText  string
	Threshold      float64
	TTL            time.Duration
}

// LookupResult reports a hit/miss plus separate latency components and the
// embedding vector for later populate reuse.
type LookupResult struct {
	Hit                   bool
	Entry                 *exactcache.Entry
	Reason                string
	Vector                []float32
	EmbeddingModelName    string
	EmbeddingModelVersion string
	EmbedLatency          time.Duration
	SearchLatency         time.Duration
	TotalLatency          time.Duration
}

// EmbedText embeds one text under SEMANTIC_EMBED_TIMEOUT. The returned reason is
// empty on success.
func (r *Runtime) EmbedText(parent context.Context, text string) (Embedding, time.Duration, string) {
	start := time.Now()
	if r == nil || r.embedder == nil {
		return Embedding{}, 0, "embedder_unavailable"
	}
	if strings.TrimSpace(text) == "" {
		return Embedding{}, 0, "empty_text"
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, r.embedTimeout)
	emb, err := r.embedder.Embed(ctx, text)
	ctxErr := ctx.Err()
	cancel()
	elapsed := time.Since(start)
	if err != nil {
		message := strings.ToLower(err.Error())
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctxErr, context.DeadlineExceeded) || strings.Contains(message, "timeout") {
			return Embedding{}, elapsed, "embed_timeout"
		}
		return Embedding{}, elapsed, "embed_error"
	}
	if err := validateEmbedding(emb.Values); err != nil {
		return Embedding{}, elapsed, "embed_invalid"
	}
	if strings.TrimSpace(emb.ModelVersion) == "" || strings.TrimSpace(emb.ModelName) == "" {
		return Embedding{}, elapsed, "embed_invalid"
	}
	return Embedding{
		Values:       append([]float32(nil), emb.Values...),
		ModelName:    emb.ModelName,
		ModelVersion: emb.ModelVersion,
	}, elapsed, ""
}

// Lookup embeds the final user message once and searches the hard partition.
func (r *Runtime) Lookup(parent context.Context, input LookupInput) LookupResult {
	start := time.Now()
	var result LookupResult
	finish := func(reason string) LookupResult {
		result.Reason = reason
		result.TotalLatency = time.Since(start)
		return result
	}
	if r == nil {
		return finish("disabled")
	}
	if r.store == nil {
		return finish("store_unavailable")
	}
	if strings.TrimSpace(input.FinalUserText) == "" {
		return finish("empty_text")
	}
	embedding, embedLatency, reason := r.EmbedText(parent, input.FinalUserText)
	result.EmbedLatency = embedLatency
	if reason != "" {
		return finish(reason)
	}
	result.Vector = embedding.Values
	result.EmbeddingModelName = embedding.ModelName
	result.EmbeddingModelVersion = embedding.ModelVersion

	threshold := input.Threshold
	if threshold <= 0 {
		threshold = r.threshold
	}
	searchStart := time.Now()
	if parent == nil {
		parent = context.Background()
	}
	searchCtx, cancel := context.WithTimeout(parent, r.searchTimeout)
	match, err := r.store.Lookup(searchCtx, Query{
		TenantID:              input.TenantID,
		CacheEpoch:            input.CacheEpoch,
		PartitionHash:         input.PartitionHash,
		EmbeddingModelVersion: embedding.ModelVersion,
		Embedding:             embedding.Values,
		Threshold:             threshold,
	})
	searchErr := searchCtx.Err()
	cancel()
	result.SearchLatency = time.Since(searchStart)
	if err != nil {
		if errors.Is(err, ErrMiss) {
			return finish("below_threshold")
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(searchErr, context.DeadlineExceeded) {
			return finish("search_timeout")
		}
		return finish("postgres_unavailable")
	}
	if match == nil || match.Entry == nil {
		return finish("below_threshold")
	}
	if 1.0-match.Distance < threshold {
		return finish("below_threshold")
	}
	result.Hit = true
	result.Entry = match.Entry
	r.queue.enqueue(queueJob{kind: jobHit, tenant: input.TenantID, hitID: match.ID})
	return finish("semantic_hit")
}

// PopulateInput carries the already-computed embedding and completed response
// entry to the async populate worker.
type PopulateInput struct {
	TenantID              string
	CacheEpoch            string
	PartitionHash         string
	Embedding             []float32
	EmbeddingModelName    string
	EmbeddingModelVersion string
	Entry                 *exactcache.Entry
	TTL                   time.Duration
}

// EnqueuePopulate schedules an async write without re-embedding.
func (r *Runtime) EnqueuePopulate(input PopulateInput) bool {
	if r == nil || r.store == nil || r.queue == nil || input.Entry == nil {
		return false
	}
	if len(input.Embedding) != EmbeddingDim || strings.TrimSpace(input.TenantID) == "" ||
		strings.TrimSpace(input.CacheEpoch) == "" || strings.TrimSpace(input.PartitionHash) == "" ||
		strings.TrimSpace(input.EmbeddingModelVersion) == "" {
		return false
	}
	served := input.Entry.ServedModel
	if served == "" {
		served = input.Entry.Response.Model
	}
	if served == "" {
		return false
	}
	if r.maxEntryBytes > 0 {
		if size, err := exactcache.EntrySize(input.Entry); err != nil || size > r.maxEntryBytes {
			return false
		}
	}
	blob, err := exactcache.EncodeEntry(input.Entry)
	if err != nil {
		return false
	}
	ttl := input.TTL
	if ttl <= 0 {
		ttl = r.defaultTTL
	}
	createdAt := input.Entry.CreatedAt.UTC()
	if createdAt.IsZero() {
		createdAt = r.now().UTC()
	}
	return r.queue.enqueue(queueJob{
		kind: jobInsert,
		input: InsertInput{
			TenantID:              input.TenantID,
			CacheEpoch:            input.CacheEpoch,
			PartitionHash:         input.PartitionHash,
			Embedding:             append([]float32(nil), input.Embedding...),
			EmbeddingModelName:    input.EmbeddingModelName,
			EmbeddingModelVersion: input.EmbeddingModelVersion,
			ServedModel:           served,
			ResponseBlob:          blob,
			Usage:                 input.Entry.Usage,
			CreatedAt:             createdAt,
			ExpiresAt:             createdAt.Add(ttl),
		},
	})
}

// Wait waits for queued background jobs.
func (r *Runtime) Wait(ctx context.Context) error {
	if r == nil {
		return nil
	}
	return r.queue.wait(ctx)
}

// Dropped returns the number of dropped background jobs.
func (r *Runtime) Dropped() int64 {
	if r == nil || r.queue == nil {
		return 0
	}
	return r.queue.dropped.Load()
}

// Written returns the number of completed background inserts.
func (r *Runtime) Written() int64 {
	if r == nil || r.queue == nil {
		return 0
	}
	return r.queue.written.Load()
}

// Close stops workers and closes the store.
func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	if r.queue != nil {
		r.queue.close()
	}
	if r.store != nil {
		r.store.Close()
	}
	return nil
}
