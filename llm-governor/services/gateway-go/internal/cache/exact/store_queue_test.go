package exact

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func TestEntryEncodeDecodeRoundTrip(t *testing.T) {
	entry := NewEntry(&interfaces.Response{
		ID:           "chatcmpl-1",
		Object:       "chat.completion",
		Created:      1700000000,
		Model:        "fast",
		Role:         "assistant",
		Content:      "hello cached world",
		FinishReason: "stop",
		Usage:        interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18},
	}, "fast", time.Unix(1700000001, 0).UTC())
	encoded, err := EncodeEntry(entry)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) == 0 {
		t.Fatal("empty encoded entry")
	}
	decoded, err := DecodeEntry(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.ServedModel != "fast" || decoded.Response.Content != "hello cached world" ||
		decoded.Usage.PromptTokens != 10 || decoded.Usage.CompletionTokens != 8 ||
		!decoded.CreatedAt.Equal(time.Unix(1700000001, 0).UTC()) {
		t.Fatalf("decoded entry = %+v", decoded)
	}
	if _, err := DecodeEntry([]byte("not-gzip")); err == nil {
		t.Fatal("expected decode error")
	}
}

func TestMemoryStoreTTLAndMiss(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	store := NewMemoryStore(2)
	store.now = func() time.Time { return now }
	entry := NewEntry(&interfaces.Response{Model: "fast", Content: "ok", FinishReason: "stop"}, "fast", now)
	if err := store.Set(context.Background(), "key", entry, time.Second); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(context.Background(), "key")
	if err != nil || got == nil {
		t.Fatalf("get = %v, %v", got, err)
	}
	now = now.Add(2 * time.Second)
	if _, err := store.Get(context.Background(), "key"); err == nil {
		t.Fatal("expected expired miss")
	}
}

func TestRedisStoreFailureIsFastError(t *testing.T) {
	store := NewRedisStore(RedisOptions{Addr: "127.0.0.1:1", OpTimeout: 50 * time.Millisecond, PoolSize: 2})
	defer store.Close()
	start := time.Now()
	if _, err := store.Get(context.Background(), "missing"); err == nil {
		t.Fatal("expected redis down error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("redis down lookup took %s", elapsed)
	}
}

func TestPopulateQueueFullDropsWithoutBlocking(t *testing.T) {
	blocking := &blockingStore{started: make(chan struct{}, 1), release: make(chan struct{})}
	queue := NewPopulateQueue(blocking, 1, 1, 1<<20, nil)
	defer queue.Close()
	entry := NewEntry(&interfaces.Response{Model: "fast", Content: "ok", FinishReason: "stop"}, "fast", time.Now())

	if !queue.Enqueue(PopulateJob{Key: "one", Entry: entry, TTL: time.Minute}) {
		t.Fatal("first enqueue rejected")
	}
	select {
	case <-blocking.started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	if !queue.Enqueue(PopulateJob{Key: "two", Entry: entry, TTL: time.Minute}) {
		t.Fatal("second enqueue rejected")
	}
	start := time.Now()
	if queue.Enqueue(PopulateJob{Key: "three", Entry: entry, TTL: time.Minute}) {
		t.Fatal("third enqueue should drop on full queue")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("enqueue blocked for %s", elapsed)
	}
	if queue.Dropped() != 1 {
		t.Fatalf("dropped = %d, want 1", queue.Dropped())
	}
	close(blocking.release)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := queue.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

type blockingStore struct {
	mu      sync.Mutex
	started chan struct{}
	release chan struct{}
	once    sync.Once
	writes  int
}

func (s *blockingStore) Get(context.Context, string) (*Entry, error) { return nil, ErrMiss }
func (s *blockingStore) Set(_ context.Context, _ string, _ *Entry, _ time.Duration) error {
	s.once.Do(func() {
		s.started <- struct{}{}
		<-s.release
	})
	s.mu.Lock()
	s.writes++
	s.mu.Unlock()
	return nil
}
