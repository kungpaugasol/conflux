// Package engine executes provider requests with deadlines, concurrency limits,
// streaming SSE framing, cancellation, and observability hooks.
package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/traces"
	"go.opentelemetry.io/otel/trace"
)

// ErrQueueTimeout is returned when a request waits longer than QueueWaitTimeout
// for a concurrency slot.
var ErrQueueTimeout = errors.New("queue wait timeout exceeded")

const (
	defaultRequestTimeout   = 30 * time.Second
	defaultMaxInflight      = 256
	defaultQueueWaitTimeout = 250 * time.Millisecond
	maxPooledBufferBytes    = 64 << 10
)

// ReleaseFunc releases a pre-execute reservation. It may be nil.
type ReleaseFunc func()

// PreExecuteHook runs after model resolution and semaphore acquisition and
// before upstream execution. Phase 4 can use it for budget reservation.
type PreExecuteHook interface {
	PreExecute(ctx context.Context, req *interfaces.Request) (ReleaseFunc, error)
}

// PreExecuteHookFunc adapts a function to PreExecuteHook.
type PreExecuteHookFunc func(ctx context.Context, req *interfaces.Request) (ReleaseFunc, error)

// PreExecute implements PreExecuteHook.
func (f PreExecuteHookFunc) PreExecute(ctx context.Context, req *interfaces.Request) (ReleaseFunc, error) {
	return f(ctx, req)
}

type noopPreExecuteHook struct{}

func (noopPreExecuteHook) PreExecute(context.Context, *interfaces.Request) (ReleaseFunc, error) {
	return func() {}, nil
}

// ModelResolver maps a model name to a provider.
type ModelResolver interface {
	ProviderForModel(model string) (interfaces.Provider, error)
}

// StreamWriter is the SSE output surface used by RunStream.
type StreamWriter interface {
	Header() http.Header
	WriteHeader(statusCode int)
	Write(p []byte) (int, error)
	Flush()
}

// Outcome is the per-request record passed to Observer.
type Outcome struct {
	Model        string
	Provider     string
	Stream       bool
	StatusCode   int
	Duration     time.Duration
	TimeToFirst  time.Duration
	ChunkCount   int
	Usage        interfaces.Usage
	ErrorKind    interfaces.ErrorKind
	ClientClosed bool
}

// Observer receives inflight gauge deltas and per-request outcomes.
type Observer interface {
	IncInflight()
	DecInflight()
	RecordOutcome(Outcome)
}

type noopObserver struct{}

func (noopObserver) IncInflight()          {}
func (noopObserver) DecInflight()          {}
func (noopObserver) RecordOutcome(Outcome) {}

// Options configures an Engine.
type Options struct {
	Resolver         ModelResolver
	RequestTimeout   time.Duration
	MaxInflight      int
	QueueWaitTimeout time.Duration
	PreExecute       PreExecuteHook
	Governance       GovernanceHook
	Observer         Observer
	ProviderDuration func(context.Context, time.Duration)
	Tracer           *traces.Tracer
	Logger           *slog.Logger
}

// Engine runs completion requests against registered providers.
type Engine struct {
	resolver         ModelResolver
	requestTimeout   time.Duration
	queueWaitTimeout time.Duration
	sem              chan struct{}
	preExecute       PreExecuteHook
	governance       GovernanceHook
	observer         Observer
	providerDuration func(context.Context, time.Duration)
	tracer           *traces.Tracer
	logger           *slog.Logger
	inflight         atomic.Int64
	bufferPool       sync.Pool
}

// New builds an Engine with defaulted options.
func New(opts Options) (*Engine, error) {
	if opts.Resolver == nil {
		return nil, fmt.Errorf("engine: resolver must not be nil")
	}
	if opts.RequestTimeout < 0 {
		return nil, fmt.Errorf("engine: request timeout must be positive")
	}
	if opts.MaxInflight < 0 {
		return nil, fmt.Errorf("engine: max inflight must be positive")
	}
	if opts.QueueWaitTimeout < 0 {
		return nil, fmt.Errorf("engine: queue wait timeout must be positive")
	}
	requestTimeout := opts.RequestTimeout
	if requestTimeout == 0 {
		requestTimeout = defaultRequestTimeout
	}
	maxInflight := opts.MaxInflight
	if maxInflight == 0 {
		maxInflight = defaultMaxInflight
	}
	queueWaitTimeout := opts.QueueWaitTimeout
	if queueWaitTimeout == 0 {
		queueWaitTimeout = defaultQueueWaitTimeout
	}
	preExecute := opts.PreExecute
	if preExecute == nil {
		preExecute = noopPreExecuteHook{}
	}
	governance := opts.Governance
	if isNilHook(governance) {
		governance = nil
	}
	if governance == nil {
		if hook, ok := preExecute.(GovernanceHook); ok && !isNilHook(hook) {
			governance = hook
		}
	}
	observer := opts.Observer
	if observer == nil {
		observer = noopObserver{}
	}
	e := &Engine{
		resolver:         opts.Resolver,
		requestTimeout:   requestTimeout,
		queueWaitTimeout: queueWaitTimeout,
		sem:              make(chan struct{}, maxInflight),
		preExecute:       preExecute,
		governance:       governance,
		observer:         observer,
		providerDuration: opts.ProviderDuration,
		tracer:           opts.Tracer,
		logger:           opts.Logger,
	}
	e.bufferPool.New = func() any { return bytes.NewBuffer(make([]byte, 0, 1024)) }
	return e, nil
}

func isNilHook(hook GovernanceHook) bool {
	if hook == nil {
		return true
	}
	value := reflect.ValueOf(hook)
	switch value.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func:
		return value.IsNil()
	default:
		return false
	}
}

// Inflight returns the current number of slots in use.
func (e *Engine) Inflight() int {
	return int(e.inflight.Load())
}

// StreamError reports a streaming failure and whether response bytes were
// already committed before the failure.
type StreamError struct {
	Err       error
	Committed bool
}

// Error implements error.
func (e *StreamError) Error() string {
	if e == nil || e.Err == nil {
		return "stream error"
	}
	return e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *StreamError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *Engine) requestContext(parent context.Context, clientTimeout time.Duration) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	timeout := e.requestTimeout
	if clientTimeout > 0 && clientTimeout < timeout {
		timeout = clientTimeout
	}
	if timeout <= 0 {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, timeout)
}

func (e *Engine) acquire(ctx context.Context) error {
	wait := e.queueWaitTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < wait {
			wait = remaining
		}
	}
	if wait <= 0 {
		if err := ctx.Err(); err != nil {
			return interfaces.NormalizeError(ctx, err)
		}
		return ErrQueueTimeout
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return interfaces.NormalizeError(ctx, ctx.Err())
	case e.sem <- struct{}{}:
		e.inflight.Add(1)
		e.observer.IncInflight()
		return nil
	case <-timer.C:
		if err := ctx.Err(); err != nil {
			return interfaces.NormalizeError(ctx, err)
		}
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return interfaces.NormalizeError(ctx, context.DeadlineExceeded)
		}
		return ErrQueueTimeout
	}
}

func (e *Engine) releaseSlot() {
	<-e.sem
	e.inflight.Add(-1)
	e.observer.DecInflight()
}

func (e *Engine) recordProviderDuration(ctx context.Context, started time.Time) {
	if e.providerDuration != nil {
		e.providerDuration(ctx, time.Since(started))
	}
}

func (e *Engine) startExecuteSpan(ctx context.Context) trace.Span {
	if e.tracer == nil {
		return nil
	}
	_, span := e.tracer.Start(ctx, "stage.execute")
	return span
}

func (e *Engine) finishExecuteSpan(span trace.Span, outcome Outcome, err error) {
	if span == nil {
		return
	}
	span.SetAttributes(
		traces.AttrProvider.String(outcome.Provider),
		traces.AttrModel.String(outcome.Model),
	)
	traces.End(span, err)
}

// Run executes a non-streaming completion.
func (e *Engine) Run(ctx context.Context, req *interfaces.Request, clientTimeout time.Duration) (*interfaces.Response, error) {
	if e.governance != nil {
		return e.runGoverned(ctx, req, clientTimeout)
	}
	if req == nil {
		req = &interfaces.Request{}
	}
	start := time.Now()
	outcome := Outcome{Model: req.Model}
	execSpan := e.startExecuteSpan(ctx)
	finish := func(err error, status int, clientClosed bool) {
		outcome.Duration = time.Since(start)
		outcome.StatusCode = status
		outcome.ClientClosed = clientClosed
		if err != nil {
			outcome.ErrorKind = errorKind(err)
		}
		e.finishExecuteSpan(execSpan, outcome, err)
		e.observer.RecordOutcome(outcome)
	}

	reqCtx, cancel := e.requestContext(ctx, clientTimeout)
	defer cancel()

	provider, err := e.resolver.ProviderForModel(req.Model)
	if err != nil {
		finish(err, http.StatusNotFound, false)
		return nil, err
	}
	outcome.Provider = provider.Name()

	if err := e.acquire(reqCtx); err != nil {
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return nil, err
	}
	defer e.releaseSlot()

	release, err := e.preExecute.PreExecute(reqCtx, req)
	if err != nil {
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return nil, err
	}
	if release != nil {
		defer release()
	}

	providerStart := time.Now()
	resp, err := provider.Execute(reqCtx, req)
	e.recordProviderDuration(reqCtx, providerStart)
	if err != nil {
		var pe *interfaces.ProviderError
		if !errors.As(err, &pe) {
			if errors.Is(err, ErrQueueTimeout) {
				pe = nil
			} else {
				err = interfaces.NormalizeError(reqCtx, err)
			}
		}
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return nil, err
	}
	finish(nil, http.StatusOK, false)
	return resp, nil
}

// RunStream executes a streaming completion and writes SSE events to w.
func (e *Engine) RunStream(ctx context.Context, req *interfaces.Request, clientTimeout time.Duration, w StreamWriter) error {
	if req == nil {
		req = &interfaces.Request{}
	}
	if w == nil {
		return &StreamError{Err: &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Message: "stream writer is nil"}}
	}
	if e.governance != nil {
		return e.runStreamGoverned(ctx, req, clientTimeout, w)
	}
	start := time.Now()
	outcome := Outcome{Model: req.Model, Stream: true}
	execSpan := e.startExecuteSpan(ctx)
	var firstChunkAt time.Time
	var usageSeen bool
	finish := func(err error, status int, clientClosed bool) {
		outcome.Duration = time.Since(start)
		outcome.StatusCode = status
		outcome.ClientClosed = clientClosed
		if !firstChunkAt.IsZero() {
			outcome.TimeToFirst = firstChunkAt.Sub(start)
		}
		if clientClosed {
			outcome.ErrorKind = interfaces.ErrorCanceled
		} else if err != nil {
			outcome.ErrorKind = errorKind(err)
		}
		e.finishExecuteSpan(execSpan, outcome, err)
		e.observer.RecordOutcome(outcome)
	}

	reqCtx, cancel := e.requestContext(ctx, clientTimeout)
	defer cancel()

	provider, err := e.resolver.ProviderForModel(req.Model)
	if err != nil {
		finish(err, http.StatusNotFound, false)
		return &StreamError{Err: err}
	}
	outcome.Provider = provider.Name()

	if err := e.acquire(reqCtx); err != nil {
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return &StreamError{Err: err}
	}
	defer e.releaseSlot()

	release, err := e.preExecute.PreExecute(reqCtx, req)
	if err != nil {
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return &StreamError{Err: err}
	}
	if release != nil {
		defer release()
	}

	providerStart := time.Now()
	stream, err := provider.Stream(reqCtx, req)
	e.recordProviderDuration(reqCtx, providerStart)
	if err != nil {
		if !errors.As(err, new(*interfaces.ProviderError)) && !errors.Is(err, ErrQueueTimeout) {
			err = interfaces.NormalizeError(reqCtx, err)
		}
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return &StreamError{Err: err}
	}
	defer stream.Close()

	buf := e.bufferPool.Get().(*bytes.Buffer)
	defer e.putBuffer(buf)

	committed := false
	var lastID, lastModel string
	var lastCreated int64
	commit := func() {
		if committed {
			return
		}
		header := w.Header()
		header.Set("Content-Type", "text/event-stream")
		header.Set("Cache-Control", "no-cache")
		header.Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		committed = true
	}

	for {
		nextStart := time.Now()
		chunk, nextErr := stream.Next()
		e.recordProviderDuration(reqCtx, nextStart)
		if nextErr != nil {
			var providerErr *interfaces.ProviderError
			isProviderErr := errors.As(nextErr, &providerErr)
			if nextErr == io.EOF || (errors.Is(nextErr, io.EOF) && !isProviderErr) {
				commit()
				if !usageSeen {
					synthetic := interfaces.Chunk{
						ID:      lastID,
						Object:  "chat.completion.chunk",
						Created: lastCreated,
						Model:   lastModel,
						Usage:   &interfaces.Usage{},
					}
					if synthetic.Model == "" {
						synthetic.Model = req.Model
					}
					if writeErr := e.writeChunkEvent(w, buf, synthetic, req.Model); writeErr != nil {
						outcome.ClientClosed = true
						finish(writeErr, 499, true)
						return &StreamError{Err: writeErr, Committed: true}
					}
					outcome.ChunkCount++
					if firstChunkAt.IsZero() {
						firstChunkAt = time.Now()
					}
				}
				if writeErr := e.writeDone(w, buf); writeErr != nil {
					outcome.ClientClosed = true
					finish(writeErr, 499, true)
					return &StreamError{Err: writeErr, Committed: true}
				}
				finish(nil, http.StatusOK, false)
				return nil
			}

			if !isProviderErr && !errors.Is(nextErr, ErrQueueTimeout) {
				nextErr = interfaces.NormalizeError(reqCtx, nextErr)
			}
			status, clientClosed := outcomeStatus(reqCtx, nextErr)
			if !committed {
				finish(nextErr, status, clientClosed)
				return &StreamError{Err: nextErr}
			}
			if !clientClosed {
				e.writeStreamError(w, buf, nextErr)
			}
			if e.logger != nil {
				_, message, _, _ := statusEnvelope(nextErr)
				e.logger.Warn("stream failed after commit",
					"model", req.Model,
					"provider", outcome.Provider,
					"status", status,
					"kind", errorKind(nextErr),
					"message", message,
				)
			}
			finish(nextErr, status, clientClosed)
			return &StreamError{Err: nextErr, Committed: true}
		}

		if chunk.Usage != nil {
			usageSeen = true
			outcome.Usage = *chunk.Usage
		}
		if chunk.ID != "" {
			lastID = chunk.ID
		}
		if chunk.Model != "" {
			lastModel = chunk.Model
		}
		if chunk.Created != 0 {
			lastCreated = chunk.Created
		}
		commit()
		if err := e.writeChunkEvent(w, buf, chunk, req.Model); err != nil {
			if e.logger != nil {
				e.logger.Warn("stream client write failed", "model", req.Model, "err", err)
			}
			finish(err, 499, true)
			return &StreamError{Err: err, Committed: true}
		}
		if firstChunkAt.IsZero() {
			firstChunkAt = time.Now()
		}
		outcome.ChunkCount++
	}
}

func (e *Engine) putBuffer(buf *bytes.Buffer) {
	if buf.Cap() > maxPooledBufferBytes {
		return
	}
	buf.Reset()
	e.bufferPool.Put(buf)
}

func errorKind(err error) interfaces.ErrorKind {
	if errors.Is(err, ErrQueueTimeout) {
		return interfaces.ErrorRateLimited
	}
	var pe *interfaces.ProviderError
	if errors.As(err, &pe) && pe != nil {
		return pe.Kind
	}
	return interfaces.ErrorNetwork
}

func outcomeStatus(ctx context.Context, err error) (status int, clientClosed bool) {
	if ctx != nil && errors.Is(ctx.Err(), context.Canceled) {
		return 499, true
	}
	if errors.Is(err, context.Canceled) || errorKind(err) == interfaces.ErrorCanceled {
		return 499, true
	}
	status, _, _, _ = statusEnvelope(err)
	if ctx != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) && status != http.StatusTooManyRequests {
		return http.StatusGatewayTimeout, false
	}
	return status, false
}

func statusEnvelope(err error) (status int, message, errType, code string) {
	if errors.Is(err, ErrQueueTimeout) {
		return http.StatusTooManyRequests, "queue wait timeout exceeded", "rate_limit_error", "queue_timeout"
	}
	var pe *interfaces.ProviderError
	if errors.As(err, &pe) && pe != nil {
		msg := pe.Message
		switch pe.Kind {
		case interfaces.ErrorTimeout:
			if msg == "" {
				msg = "upstream request timed out"
			}
			return http.StatusGatewayTimeout, msg, "server_error", "upstream_timeout"
		case interfaces.ErrorCanceled:
			if msg == "" {
				msg = "request canceled"
			}
			return 499, msg, "server_error", "request_canceled"
		case interfaces.ErrorUpstream4xx:
			if msg == "" {
				msg = "upstream rejected request"
			}
			status := pe.Status
			if status < 400 || status >= 500 {
				status = http.StatusBadRequest
			}
			return status, msg, "invalid_request_error", "upstream_error"
		case interfaces.ErrorUpstream5xx:
			if msg == "" {
				msg = "upstream request failed"
			}
			return http.StatusBadGateway, msg, "server_error", "upstream_error"
		case interfaces.ErrorRateLimited:
			if msg == "" {
				msg = "upstream rate limit exceeded"
			}
			return http.StatusTooManyRequests, msg, "rate_limit_error", "rate_limit_exceeded"
		case interfaces.ErrorNetwork:
			if msg == "" {
				msg = "upstream network error"
			}
			return http.StatusBadGateway, msg, "server_error", "upstream_network_error"
		default:
			if msg == "" {
				msg = "upstream request failed"
			}
			return http.StatusBadGateway, msg, "server_error", "upstream_error"
		}
	}
	msg := "upstream request failed"
	if err != nil && err.Error() != "" {
		msg = err.Error()
	}
	return http.StatusBadGateway, msg, "server_error", "upstream_error"
}
