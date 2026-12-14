package exact

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Store persists exact cache entries. Cache errors are treated as misses by
// callers and must never fail a request.
type Store interface {
	Get(ctx context.Context, key string) (*Entry, error)
	Set(ctx context.Context, key string, entry *Entry, ttl time.Duration) error
}

// RedisOptions configures the shared Redis cache client.
type RedisOptions struct {
	Addr        string
	Prefix      string
	OpTimeout   time.Duration
	PoolSize    int
	MinIdle     int
	DialTimeout time.Duration
}

// RedisStore stores compressed entries in Redis with per-operation deadlines.
type RedisStore struct {
	client    *redis.Client
	prefix    string
	opTimeout time.Duration
}

// NewRedisStore builds a shared Redis client. It does not connect or ping, so
// the gateway can start and serve while Redis is down.
func NewRedisStore(opts RedisOptions) *RedisStore {
	if opts.Addr == "" {
		opts.Addr = "localhost:6379"
	}
	if opts.Prefix == "" {
		opts.Prefix = "conflux:cache:exact:"
	}
	if opts.OpTimeout <= 0 {
		opts.OpTimeout = 3 * time.Millisecond
	}
	if opts.PoolSize <= 0 {
		opts.PoolSize = 16
	}
	dialTimeout := opts.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = opts.OpTimeout
	}
	client := redis.NewClient(&redis.Options{
		Addr:         opts.Addr,
		PoolSize:     opts.PoolSize,
		MinIdleConns: opts.MinIdle,
		DialTimeout:  dialTimeout,
		ReadTimeout:  opts.OpTimeout,
		WriteTimeout: opts.OpTimeout,
		MaxRetries:   -1,
		PoolTimeout:  opts.OpTimeout,
	})
	return &RedisStore{
		client:    client,
		prefix:    opts.Prefix,
		opTimeout: opts.OpTimeout,
	}
}

// NewRedisStoreWithClient wraps an existing go-redis client.
func NewRedisStoreWithClient(client *redis.Client, prefix string, opTimeout time.Duration) *RedisStore {
	if client == nil {
		return nil
	}
	if prefix == "" {
		prefix = "conflux:cache:exact:"
	}
	if opTimeout <= 0 {
		opTimeout = 3 * time.Millisecond
	}
	return &RedisStore{client: client, prefix: prefix, opTimeout: opTimeout}
}

func (s *RedisStore) opContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, s.opTimeout)
}

// Get returns the compressed entry for key or ErrMiss.
func (s *RedisStore) Get(ctx context.Context, key string) (*Entry, error) {
	if s == nil || s.client == nil {
		return nil, errors.New("cache: redis store unavailable")
	}
	opCtx, cancel := s.opContext(ctx)
	defer cancel()
	data, err := s.client.Get(opCtx, s.prefix+key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrMiss
	}
	if err != nil {
		return nil, err
	}
	return DecodeEntry(data)
}

// Set stores a compressed entry with TTL.
func (s *RedisStore) Set(ctx context.Context, key string, entry *Entry, ttl time.Duration) error {
	if s == nil || s.client == nil {
		return errors.New("cache: redis store unavailable")
	}
	data, err := EncodeEntry(entry)
	if err != nil {
		return err
	}
	opCtx, cancel := s.opContext(ctx)
	defer cancel()
	return s.client.Set(opCtx, s.prefix+key, data, ttl).Err()
}

// Close closes the underlying Redis client.
func (s *RedisStore) Close() error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Close()
}

type memoryItem struct {
	entry   *Entry
	expires time.Time
}

// MemoryStore is an in-memory Store for tests and local benchmarks.
type MemoryStore struct {
	mu      sync.RWMutex
	items   map[string]memoryItem
	now     func() time.Time
	maxSize int
}

// NewMemoryStore builds an in-memory exact cache store.
func NewMemoryStore(maxEntries int) *MemoryStore {
	store := &MemoryStore{
		items:   make(map[string]memoryItem),
		now:     time.Now,
		maxSize: maxEntries,
	}
	return store
}

// Get returns a cached entry if present and unexpired.
func (m *MemoryStore) Get(ctx context.Context, key string) (*Entry, error) {
	if m == nil {
		return nil, ErrMiss
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	m.mu.RLock()
	item, ok := m.items[key]
	m.mu.RUnlock()
	if !ok {
		return nil, ErrMiss
	}
	if !item.expires.IsZero() && !m.now().Before(item.expires) {
		m.mu.Lock()
		delete(m.items, key)
		m.mu.Unlock()
		return nil, ErrMiss
	}
	return item.entry, nil
}

// Set stores an entry with an optional TTL.
func (m *MemoryStore) Set(ctx context.Context, key string, entry *Entry, ttl time.Duration) error {
	if m == nil {
		return fmt.Errorf("cache: nil memory store")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	var expires time.Time
	if ttl > 0 {
		expires = m.now().Add(ttl)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.maxSize > 0 && len(m.items) >= m.maxSize {
		if _, exists := m.items[key]; !exists {
			for existingKey, item := range m.items {
				if item.expires.IsZero() || !m.now().Before(item.expires) {
					delete(m.items, existingKey)
					break
				}
			}
			if len(m.items) >= m.maxSize {
				for existingKey := range m.items {
					delete(m.items, existingKey)
					break
				}
			}
		}
	}
	m.items[key] = memoryItem{entry: entry, expires: expires}
	return nil
}

// Len returns the number of stored keys.
func (m *MemoryStore) Len() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.items)
}
