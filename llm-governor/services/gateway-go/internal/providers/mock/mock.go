// Package mock provides a deterministic test and benchmark provider with fault injection.
package mock

import (
	"context"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

const (
	defaultContent = "This is a mock response from LLM Governor."
	defaultID      = "chatcmpl-mock"
	defaultCreated = int64(1700000000)
)

// Config controls deterministic responses and fault injection.
type Config struct {
	Name             string
	Content          string
	ChunkCount       int
	ChunkDelay       time.Duration
	Latency          time.Duration
	ErrorAfterChunks *int
	ErrorKind        interfaces.ErrorKind
	ErrorStatus      int
	ErrorMessage     string
	Retryable        bool
	Hang             bool
	Usage            *interfaces.Usage
}

// Provider is a deterministic mock upstream provider.
type Provider struct {
	cfg Config
}

// New creates a mock provider with configuration defaults applied.
func New(cfg Config) *Provider {
	if strings.TrimSpace(cfg.Name) == "" {
		cfg.Name = "mock"
	}
	if cfg.Content == "" {
		cfg.Content = defaultContent
	}
	if cfg.ChunkCount <= 0 {
		cfg.ChunkCount = 1
	}
	if cfg.Usage == nil {
		cfg.Usage = &interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18}
	}
	return &Provider{cfg: cfg}
}

// Name returns the provider name.
func (p *Provider) Name() string {
	return p.cfg.Name
}

// Execute returns a deterministic non-streaming response subject to injected faults.
func (p *Provider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.wait(ctx, p.cfg.Latency, nil); err != nil {
		return nil, err
	}
	if p.cfg.Hang {
		<-ctx.Done()
		return nil, interfaces.NormalizeError(ctx, ctx.Err())
	}
	if p.cfg.ErrorAfterChunks != nil {
		return nil, p.injectedError()
	}
	model := ""
	if req != nil {
		model = req.Model
	}
	return &interfaces.Response{
		ID:           defaultID,
		Object:       "chat.completion",
		Created:      defaultCreated,
		Model:        model,
		Role:         "assistant",
		Content:      p.cfg.Content,
		FinishReason: "stop",
		Usage:        *p.cfg.Usage,
	}, nil
}

// Stream returns a deterministic chunk stream ending with a usage chunk and io.EOF.
func (p *Provider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.wait(ctx, 0, nil); err != nil {
		return nil, err
	}
	model := ""
	if req != nil {
		model = req.Model
	}
	usage := *p.cfg.Usage
	return &streamReader{
		ctx:    ctx,
		cfg:    p.cfg,
		model:  model,
		pieces: splitContent(p.cfg.Content, p.cfg.ChunkCount),
		usage:  usage,
		done:   make(chan struct{}),
	}, nil
}

func (p *Provider) wait(ctx context.Context, delay time.Duration, done <-chan struct{}) error {
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return interfaces.NormalizeError(ctx, ctx.Err())
		case <-timer.C:
		case <-done:
			return io.EOF
		}
	}
	select {
	case <-ctx.Done():
		return interfaces.NormalizeError(ctx, ctx.Err())
	default:
	}
	return nil
}

func (p *Provider) injectedError() *interfaces.ProviderError {
	kind := p.cfg.ErrorKind
	if kind == "" {
		kind = interfaces.ErrorNetwork
	}
	message := p.cfg.ErrorMessage
	if message == "" {
		message = "mock injected error"
	}
	return &interfaces.ProviderError{
		Kind:      kind,
		Status:    p.cfg.ErrorStatus,
		Retryable: p.cfg.Retryable,
		Message:   message,
	}
}

type streamReader struct {
	ctx    context.Context
	cfg    Config
	model  string
	pieces []string
	usage  interfaces.Usage

	mu        sync.Mutex
	index     int
	emitted   int
	usageSent bool
	closed    bool
	closeOnce sync.Once
	done      chan struct{}
}

func (r *streamReader) Next() (interfaces.Chunk, error) {
	if r.isClosed() {
		return interfaces.Chunk{}, io.EOF
	}
	select {
	case <-r.ctx.Done():
		return interfaces.Chunk{}, interfaces.NormalizeError(r.ctx, r.ctx.Err())
	case <-r.done:
		return interfaces.Chunk{}, io.EOF
	default:
	}
	if r.cfg.Hang {
		select {
		case <-r.ctx.Done():
			return interfaces.Chunk{}, interfaces.NormalizeError(r.ctx, r.ctx.Err())
		case <-r.done:
			return interfaces.Chunk{}, io.EOF
		}
	}

	r.mu.Lock()
	emitted := r.emitted
	first := emitted == 0
	usageSent := r.usageSent
	r.mu.Unlock()

	if r.cfg.ErrorAfterChunks != nil && emitted >= *r.cfg.ErrorAfterChunks {
		return interfaces.Chunk{}, r.injectedError()
	}

	delay := r.cfg.ChunkDelay
	if first {
		delay = r.cfg.Latency
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-r.ctx.Done():
			timer.Stop()
			return interfaces.Chunk{}, interfaces.NormalizeError(r.ctx, r.ctx.Err())
		case <-r.done:
			timer.Stop()
			return interfaces.Chunk{}, io.EOF
		case <-timer.C:
		}
	}

	if usageSent {
		return interfaces.Chunk{}, io.EOF
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return interfaces.Chunk{}, io.EOF
	}
	if r.index < len(r.pieces) {
		piece := r.pieces[r.index]
		finish := ""
		if r.index == len(r.pieces)-1 {
			finish = "stop"
		}
		chunk := interfaces.Chunk{
			ID:           defaultID,
			Object:       "chat.completion.chunk",
			Created:      defaultCreated,
			Model:        r.model,
			Role:         "assistant",
			Content:      piece,
			FinishReason: finish,
		}
		if r.index == 0 {
			chunk.Role = "assistant"
		} else {
			chunk.Role = ""
		}
		r.index++
		r.emitted++
		return chunk, nil
	}
	if !r.usageSent {
		usage := r.usage
		r.usageSent = true
		r.emitted++
		return interfaces.Chunk{
			ID:      defaultID,
			Object:  "chat.completion.chunk",
			Created: defaultCreated,
			Model:   r.model,
			Usage:   &usage,
		}, nil
	}
	return interfaces.Chunk{}, io.EOF
}

func (r *streamReader) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
		close(r.done)
	})
	return nil
}

func (r *streamReader) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

func (r *streamReader) injectedError() *interfaces.ProviderError {
	kind := r.cfg.ErrorKind
	if kind == "" {
		kind = interfaces.ErrorNetwork
	}
	message := r.cfg.ErrorMessage
	if message == "" {
		message = "mock injected error"
	}
	return &interfaces.ProviderError{
		Kind:      kind,
		Status:    r.cfg.ErrorStatus,
		Retryable: r.cfg.Retryable,
		Message:   message,
	}
}

func splitContent(content string, count int) []string {
	if count <= 1 {
		return []string{content}
	}
	runes := []rune(content)
	pieces := make([]string, 0, count)
	if len(runes) == 0 {
		for i := 0; i < count; i++ {
			pieces = append(pieces, "")
		}
		return pieces
	}
	base := len(runes) / count
	extra := len(runes) % count
	offset := 0
	for i := 0; i < count; i++ {
		size := base
		if i < extra {
			size++
		}
		pieces = append(pieces, string(runes[offset:offset+size]))
		offset += size
	}
	return pieces
}
