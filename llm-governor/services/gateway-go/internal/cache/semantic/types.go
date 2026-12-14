package semantic

import (
	"context"
	"errors"
	"time"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

// ErrMiss indicates that no semantic cache entry matched the lookup.
var ErrMiss = errors.New("semantic: miss")

// Embedding is one embedded vector plus its model identity.
type Embedding struct {
	Values       []float32
	ModelName    string
	ModelVersion string
}

// Embedder produces the vector for the final user message only.
type Embedder interface {
	Embed(ctx context.Context, text string) (Embedding, error)
}

// Query is a hard-partitioned vector lookup.
type Query struct {
	TenantID              string
	CacheEpoch            string
	PartitionHash         string
	EmbeddingModelVersion string
	Embedding             []float32
	Threshold             float64
}

// Match is a row whose cosine similarity met the threshold.
type Match struct {
	ID         int64
	Entry      *exactcache.Entry
	Distance   float64
	Similarity float64
}

// InsertInput is a complete semantic cache row. ResponseBlob is gzip-compressed
// exact-cache entry JSON; no prompt text is stored.
type InsertInput struct {
	TenantID              string
	CacheEpoch            string
	PartitionHash         string
	Embedding             []float32
	EmbeddingModelName    string
	EmbeddingModelVersion string
	ServedModel           string
	ResponseBlob          []byte
	Usage                 interfaces.Usage
	CreatedAt             time.Time
	ExpiresAt             time.Time
}

// Store persists and searches semantic cache entries.
type Store interface {
	Lookup(ctx context.Context, query Query) (*Match, error)
	Insert(ctx context.Context, input InsertInput) error
	IncrementHit(ctx context.Context, tenantID string, id int64) error
	Close()
}

// ErrorString is a small helper for tests and callers that need a stable
// non-empty failure reason without exposing prompt content.
func ErrorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
