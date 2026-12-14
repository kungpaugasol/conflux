package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

type fakeProvider struct {
	name      string
	executeFn func(context.Context, *interfaces.Request) (*interfaces.Response, error)
	streamFn  func(context.Context, *interfaces.Request) (interfaces.StreamReader, error)
}

func (p *fakeProvider) Name() string {
	if p.name == "" {
		return "fake"
	}
	return p.name
}

func (p *fakeProvider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	if p.executeFn == nil {
		return &interfaces.Response{ID: "fake", Model: req.Model, Role: "assistant", Content: "ok"}, nil
	}
	return p.executeFn(ctx, req)
}

func (p *fakeProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	if p.streamFn == nil {
		return nil, errors.New("stream not configured")
	}
	return p.streamFn(ctx, req)
}

type fakeResolver map[string]interfaces.Provider

func (r fakeResolver) ProviderForModel(model string) (interfaces.Provider, error) {
	provider, ok := r[model]
	if !ok {
		return nil, errors.New("unknown model: " + model)
	}
	return provider, nil
}

type spyObserver struct {
	mu       sync.Mutex
	inc      int
	dec      int
	outcomes []Outcome
}

func (o *spyObserver) IncInflight() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.inc++
}
func (o *spyObserver) DecInflight() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.dec++
}
func (o *spyObserver) RecordOutcome(outcome Outcome) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.outcomes = append(o.outcomes, outcome)
}
func (o *spyObserver) lastOutcome() Outcome {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.outcomes) == 0 {
		return Outcome{}
	}
	return o.outcomes[len(o.outcomes)-1]
}

type spyWriter struct {
	header           http.Header
	body             bytes.Buffer
	status           int
	writeHeaderCalls int
	flushCalls       int
	writeCalls       int
	writeErr         error
	abortAfterFirst  bool
	firstWrite       chan struct{}
	firstOnce        sync.Once
}

func newSpyWriter() *spyWriter {
	return &spyWriter{header: make(http.Header)}
}

func (w *spyWriter) Header() http.Header { return w.header }
func (w *spyWriter) WriteHeader(status int) {
	w.writeHeaderCalls++
	if w.status == 0 {
		w.status = status
	}
}
func (w *spyWriter) Write(p []byte) (int, error) {
	w.writeCalls++
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	if w.abortAfterFirst {
		w.firstOnce.Do(func() {
			if w.firstWrite != nil {
				close(w.firstWrite)
			}
		})
		return 0, errors.New("abort after first write")
	}
	n, err := w.body.Write(p)
	if w.firstWrite != nil {
		w.firstOnce.Do(func() { close(w.firstWrite) })
	}
	return n, err
}
func (w *spyWriter) Flush() { w.flushCalls++ }

type ctxReader struct {
	ctx     context.Context
	chunks  []interfaces.Chunk
	nextErr error
	delay   time.Duration
	index   int
	first   bool
}

func (r *ctxReader) Next() (interfaces.Chunk, error) {
	if r.index > 0 && r.delay > 0 {
		timer := time.NewTimer(r.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.ctx.Done():
			return interfaces.Chunk{}, r.ctx.Err()
		}
	}
	if r.index >= len(r.chunks) {
		if r.nextErr != nil {
			err := r.nextErr
			r.nextErr = nil
			return interfaces.Chunk{}, err
		}
		if !r.first {
			r.first = true
		}
		if r.ctx.Err() != nil {
			return interfaces.Chunk{}, r.ctx.Err()
		}
		return interfaces.Chunk{}, io.EOF
	}
	chunk := r.chunks[r.index]
	r.index++
	return chunk, nil
}

func (r *ctxReader) Close() error { return nil }

func newEngine(t *testing.T, resolver ModelResolver, mutate func(*Options)) (*Engine, *spyObserver) {
	t.Helper()
	obs := &spyObserver{}
	opts := Options{
		Resolver:         resolver,
		RequestTimeout:   time.Second,
		MaxInflight:      8,
		QueueWaitTimeout: 100 * time.Millisecond,
		Observer:         obs,
	}
	if mutate != nil {
		mutate(&opts)
	}
	eng, err := New(opts)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return eng, obs
}

func TestRunSuccessAndObserver(t *testing.T) {
	var hookCalls atomic.Int32
	var releaseCalls atomic.Int32
	provider := &fakeProvider{
		name: "fake",
		executeFn: func(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
			return &interfaces.Response{ID: "id1", Model: req.Model, Content: "hello"}, nil
		},
	}
	eng, obs := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.PreExecute = PreExecuteHookFunc(func(ctx context.Context, req *interfaces.Request) (ReleaseFunc, error) {
			hookCalls.Add(1)
			if eng := ctx.Value("engine"); eng != nil {
				t.Error("unexpected context value")
			}
			return func() { releaseCalls.Add(1) }, nil
		})
	})
	// Verify hook runs after semaphore acquisition.
	eng.preExecute = PreExecuteHookFunc(func(ctx context.Context, req *interfaces.Request) (ReleaseFunc, error) {
		hookCalls.Add(1)
		if eng.Inflight() != 1 {
			t.Errorf("Inflight() inside hook = %d, want 1", eng.Inflight())
		}
		return func() { releaseCalls.Add(1) }, nil
	})

	resp, err := eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 0)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if resp.Content != "hello" {
		t.Fatalf("resp = %+v", resp)
	}
	if hookCalls.Load() != 1 || releaseCalls.Load() != 1 {
		t.Fatalf("hookCalls=%d releaseCalls=%d", hookCalls.Load(), releaseCalls.Load())
	}
	if eng.Inflight() != 0 {
		t.Fatalf("Inflight() = %d, want 0", eng.Inflight())
	}
	outcome := obs.lastOutcome()
	if outcome.Model != "m" || outcome.Provider != "fake" || outcome.StatusCode != 200 || outcome.Stream || outcome.ErrorKind != "" {
		t.Fatalf("outcome = %+v", outcome)
	}
	if obs.inc != 1 || obs.dec != 1 {
		t.Fatalf("observer inc=%d dec=%d", obs.inc, obs.dec)
	}
}

func TestRunUnknownModel(t *testing.T) {
	eng, obs := newEngine(t, fakeResolver{}, nil)
	_, err := eng.Run(context.Background(), &interfaces.Request{Model: "missing"}, 0)
	if err == nil {
		t.Fatal("Run() expected error")
	}
	if outcome := obs.lastOutcome(); outcome.StatusCode != 404 {
		t.Fatalf("outcome = %+v", outcome)
	}
	if eng.Inflight() != 0 {
		t.Fatalf("Inflight() = %d", eng.Inflight())
	}
}

func TestPreExecuteHookErrorRejectsBeforeExecution(t *testing.T) {
	var executeCalls atomic.Int32
	provider := &fakeProvider{executeFn: func(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
		executeCalls.Add(1)
		return &interfaces.Response{}, nil
	}}
	hookReleaseCalled := false
	var hookEng *Engine
	eng, obs := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.PreExecute = PreExecuteHookFunc(func(ctx context.Context, req *interfaces.Request) (ReleaseFunc, error) {
			if hookEng.Inflight() != 1 {
				t.Errorf("Inflight() inside hook = %d, want 1", hookEng.Inflight())
			}
			return func() { hookReleaseCalled = true }, &interfaces.ProviderError{Kind: interfaces.ErrorRateLimited, Message: "budget exceeded"}
		})
	})
	hookEng = eng
	_, err := eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 0)
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorRateLimited {
		t.Fatalf("Run() error = %v", err)
	}
	if executeCalls.Load() != 0 {
		t.Fatalf("Execute called %d times, want 0", executeCalls.Load())
	}
	if hookReleaseCalled {
		t.Fatal("release should not be called on hook error")
	}
	if eng.Inflight() != 0 {
		t.Fatalf("Inflight() = %d, want 0", eng.Inflight())
	}
	if obs.lastOutcome().StatusCode != 429 {
		t.Fatalf("outcome = %+v", obs.lastOutcome())
	}
}

func TestDeadlineClamping(t *testing.T) {
	provider := &fakeProvider{executeFn: func(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	eng, obs := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.RequestTimeout = 50 * time.Millisecond
	})

	start := time.Now()
	_, err := eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 10*time.Millisecond)
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorTimeout {
		t.Fatalf("short timeout error = %v", err)
	}
	if elapsed := time.Since(start); elapsed > 40*time.Millisecond {
		t.Fatalf("short timeout took %s, want ~10ms", elapsed)
	}
	if obs.lastOutcome().StatusCode != 504 {
		t.Fatalf("outcome = %+v", obs.lastOutcome())
	}

	start = time.Now()
	_, err = eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 5*time.Second)
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorTimeout {
		t.Fatalf("extended timeout error = %v", err)
	}
	if elapsed := time.Since(start); elapsed < 35*time.Millisecond || elapsed > 300*time.Millisecond {
		t.Fatalf("base timeout took %s, want ~50ms (never extended by client)", elapsed)
	}
}

func TestQueueNPlusOneWaitsAndSucceeds(t *testing.T) {
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	var calls atomic.Int32
	provider := &fakeProvider{executeFn: func(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
		if calls.Add(1) == 1 {
			entered <- struct{}{}
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &interfaces.Response{ID: "ok", Model: req.Model, Content: "done"}, nil
	}}
	eng, _ := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.MaxInflight = 1
		o.QueueWaitTimeout = 500 * time.Millisecond
		o.RequestTimeout = 2 * time.Second
	})

	firstDone := make(chan error, 1)
	go func() {
		_, err := eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 0)
		firstDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first request did not enter provider")
	}

	secondDone := make(chan error, 1)
	go func() {
		_, err := eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 0)
		secondDone <- err
	}()
	time.Sleep(25 * time.Millisecond)
	select {
	case err := <-secondDone:
		t.Fatalf("second request finished while slot held: %v", err)
	default:
	}
	if got := eng.Inflight(); got != 1 {
		t.Fatalf("Inflight() = %d, want 1", got)
	}
	close(gate)
	for _, ch := range []chan error{firstDone, secondDone} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("request error = %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("queued request did not finish")
		}
	}
	if got := eng.Inflight(); got != 0 {
		t.Fatalf("Inflight() = %d, want 0", got)
	}
}

func TestQueueWaitTimeout(t *testing.T) {
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	provider := &fakeProvider{executeFn: func(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &interfaces.Response{Model: req.Model}, nil
	}}
	eng, obs := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.MaxInflight = 1
		o.QueueWaitTimeout = 40 * time.Millisecond
		o.RequestTimeout = time.Second
	})
	firstDone := make(chan error, 1)
	go func() {
		_, err := eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 0)
		firstDone <- err
	}()
	<-entered

	start := time.Now()
	_, err := eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 0)
	if !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("Run() error = %v, want ErrQueueTimeout", err)
	}
	if elapsed := time.Since(start); elapsed < 25*time.Millisecond || elapsed > 500*time.Millisecond {
		t.Fatalf("queue timeout elapsed = %s, want ~40ms", elapsed)
	}
	if obs.lastOutcome().StatusCode != 429 || obs.lastOutcome().ErrorKind != interfaces.ErrorRateLimited {
		t.Fatalf("outcome = %+v", obs.lastOutcome())
	}
	close(gate)
	<-firstDone
	if eng.Inflight() != 0 {
		t.Fatalf("Inflight() = %d, want 0", eng.Inflight())
	}
}

func TestQueueWaitBoundedByContextDeadline(t *testing.T) {
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	provider := &fakeProvider{executeFn: func(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
		entered <- struct{}{}
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &interfaces.Response{Model: req.Model}, nil
	}}
	eng, _ := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.MaxInflight = 1
		o.QueueWaitTimeout = 5 * time.Second
		o.RequestTimeout = 5 * time.Second
	})
	firstDone := make(chan error, 1)
	go func() {
		_, err := eng.Run(context.Background(), &interfaces.Request{Model: "m"}, 0)
		firstDone <- err
	}()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := eng.Run(ctx, &interfaces.Request{Model: "m"}, 0)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("queued request did not honor context deadline: %s", elapsed)
	}
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorTimeout {
		t.Fatalf("Run() error = %v, want timeout", err)
	}
	close(gate)
	<-firstDone
}

func singleChunkProvider(chunks []interfaces.Chunk, afterErr error) *fakeProvider {
	return &fakeProvider{streamFn: func(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
		return &ctxReader{ctx: ctx, chunks: chunks, nextErr: afterErr}, nil
	}}
}

func TestRunStreamSuccessFlushOrderUsage(t *testing.T) {
	provider := singleChunkProvider([]interfaces.Chunk{
		{ID: "c1", Model: "m", Role: "assistant", Content: "hel"},
		{ID: "c1", Model: "m", Content: "lo", FinishReason: "stop"},
		{ID: "c1", Model: "m", Usage: &interfaces.Usage{PromptTokens: 3, CompletionTokens: 2, TotalTokens: 5}},
	}, nil)
	eng, obs := newEngine(t, fakeResolver{"m": provider}, nil)
	w := newSpyWriter()
	err := eng.RunStream(context.Background(), &interfaces.Request{Model: "m"}, 0, w)
	if err != nil {
		t.Fatalf("RunStream() error = %v", err)
	}
	if w.writeHeaderCalls != 1 || w.status != 200 {
		t.Fatalf("WriteHeader calls=%d status=%d", w.writeHeaderCalls, w.status)
	}
	if w.header.Get("Content-Type") != "text/event-stream" || w.header.Get("Cache-Control") != "no-cache" || w.header.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("headers = %v", w.header)
	}
	if w.flushCalls != w.writeCalls {
		t.Fatalf("flushCalls=%d writeCalls=%d, want flush per write", w.flushCalls, w.writeCalls)
	}
	events := strings.Split(strings.TrimSpace(w.body.String()), "\n\n")
	if len(events) != 4 {
		t.Fatalf("events = %d, want 4: %q", len(events), events)
	}
	if events[3] != "data: [DONE]" {
		t.Fatalf("last event = %q", events[3])
	}
	if !strings.Contains(events[0], `"content":"hel"`) || !strings.Contains(events[1], `"content":"lo"`) {
		t.Fatalf("chunk order wrong: %q", events)
	}
	if !strings.Contains(events[2], `"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}`) {
		t.Fatalf("usage chunk = %q", events[2])
	}
	outcome := obs.lastOutcome()
	if !outcome.Stream || outcome.StatusCode != 200 || outcome.ChunkCount != 3 || outcome.Usage.TotalTokens != 5 || outcome.TimeToFirst <= 0 {
		t.Fatalf("outcome = %+v", outcome)
	}
	if eng.Inflight() != 0 {
		t.Fatalf("Inflight() = %d", eng.Inflight())
	}
}

func TestRunStreamSyntheticUsageWhenMissing(t *testing.T) {
	provider := singleChunkProvider([]interfaces.Chunk{
		{ID: "c1", Model: "m", Role: "assistant", Content: "hi", FinishReason: "stop"},
	}, nil)
	eng, obs := newEngine(t, fakeResolver{"m": provider}, nil)
	w := newSpyWriter()
	if err := eng.RunStream(context.Background(), &interfaces.Request{Model: "m"}, 0, w); err != nil {
		t.Fatalf("RunStream() error = %v", err)
	}
	events := strings.Split(strings.TrimSpace(w.body.String()), "\n\n")
	if len(events) != 3 || events[2] != "data: [DONE]" {
		t.Fatalf("events = %q", events)
	}
	if !strings.Contains(events[1], `"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}`) || !strings.Contains(events[1], `"choices":[]`) {
		t.Fatalf("synthetic usage event = %q", events[1])
	}
	if obs.lastOutcome().ChunkCount != 2 {
		t.Fatalf("outcome = %+v", obs.lastOutcome())
	}
}

func TestRunStreamEscapesJSON(t *testing.T) {
	content := "a\"b\\c\nd\te\rf\b\x01g\xff"
	provider := singleChunkProvider([]interfaces.Chunk{{ID: "c1", Model: "m", Content: content}}, nil)
	eng, _ := newEngine(t, fakeResolver{"m": provider}, nil)
	w := newSpyWriter()
	if err := eng.RunStream(context.Background(), &interfaces.Request{Model: "m"}, 0, w); err != nil {
		t.Fatalf("RunStream() error = %v", err)
	}
	first := strings.SplitN(w.body.String(), "\n\n", 2)[0]
	var decoded struct {
		Choices []struct {
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(first, "data: ")), &decoded); err != nil {
		t.Fatalf("chunk JSON invalid: %v (%q)", err, first)
	}
	if len(decoded.Choices) != 1 || !strings.Contains(decoded.Choices[0].Delta.Content, "a\"b\\c\nd\te\rf\b\x01g") {
		t.Fatalf("decoded content = %q", decoded.Choices[0].Delta.Content)
	}
}

func TestRunStreamPreCommitError(t *testing.T) {
	provider := singleChunkProvider(nil, &interfaces.ProviderError{Kind: interfaces.ErrorUpstream5xx, Status: 500, Retryable: true, Message: "upstream down"})
	eng, obs := newEngine(t, fakeResolver{"m": provider}, nil)
	w := newSpyWriter()
	err := eng.RunStream(context.Background(), &interfaces.Request{Model: "m"}, 0, w)
	var streamErr *StreamError
	if !errors.As(err, &streamErr) || streamErr.Committed {
		t.Fatalf("RunStream() error = %v, want uncommitted StreamError", err)
	}
	if w.writeHeaderCalls != 0 || w.writeCalls != 0 {
		t.Fatalf("writer wrote before commit: headers=%d writes=%d", w.writeHeaderCalls, w.writeCalls)
	}
	outcome := obs.lastOutcome()
	if outcome.StatusCode != 502 || outcome.ErrorKind != interfaces.ErrorUpstream5xx {
		t.Fatalf("outcome = %+v", outcome)
	}
	if eng.Inflight() != 0 {
		t.Fatalf("Inflight() = %d", eng.Inflight())
	}
}

func TestRunStreamMidStreamError(t *testing.T) {
	provider := singleChunkProvider([]interfaces.Chunk{{ID: "c1", Model: "m", Content: "one"}},
		&interfaces.ProviderError{Kind: interfaces.ErrorUpstream5xx, Status: 500, Retryable: true, Message: "broken"})
	eng, obs := newEngine(t, fakeResolver{"m": provider}, nil)
	w := newSpyWriter()
	err := eng.RunStream(context.Background(), &interfaces.Request{Model: "m"}, 0, w)
	var streamErr *StreamError
	if !errors.As(err, &streamErr) || !streamErr.Committed {
		t.Fatalf("RunStream() error = %v, want committed StreamError", err)
	}
	if w.writeHeaderCalls != 1 || w.status != 200 {
		t.Fatalf("WriteHeader calls=%d status=%d", w.writeHeaderCalls, w.status)
	}
	body := w.body.String()
	if !strings.Contains(body, `"content":"one"`) || !strings.Contains(body, `"error"`) || strings.Contains(body, "data: [DONE]") {
		t.Fatalf("body = %q", body)
	}
	if !strings.Contains(body, `"upstream_error"`) || w.flushCalls != 2 {
		t.Fatalf("flushCalls=%d body=%q", w.flushCalls, body)
	}
	if obs.lastOutcome().StatusCode != 502 || obs.lastOutcome().ChunkCount != 1 {
		t.Fatalf("outcome = %+v", obs.lastOutcome())
	}
}

func TestRunStreamMidStreamDeadline(t *testing.T) {
	provider := &fakeProvider{streamFn: func(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
		return &blockAfterFirstReader{ctx: ctx}, nil
	}}
	eng, obs := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.RequestTimeout = 30 * time.Millisecond
	})
	w := newSpyWriter()
	start := time.Now()
	err := eng.RunStream(context.Background(), &interfaces.Request{Model: "m"}, 0, w)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("deadline took %s", elapsed)
	}
	var streamErr *StreamError
	if !errors.As(err, &streamErr) || !streamErr.Committed {
		t.Fatalf("RunStream() error = %v", err)
	}
	body := w.body.String()
	if !strings.Contains(body, `"content":"first"`) || !strings.Contains(body, `"upstream_timeout"`) || strings.Contains(body, "data: [DONE]") {
		t.Fatalf("body = %q", body)
	}
	outcome := obs.lastOutcome()
	if outcome.StatusCode != 504 || outcome.ErrorKind != interfaces.ErrorTimeout || outcome.ClientClosed {
		t.Fatalf("outcome = %+v", outcome)
	}
}

type blockAfterFirstReader struct {
	ctx  context.Context
	done bool
}

func (r *blockAfterFirstReader) Next() (interfaces.Chunk, error) {
	if !r.done {
		r.done = true
		return interfaces.Chunk{ID: "c1", Model: "m", Content: "first"}, nil
	}
	<-r.ctx.Done()
	return interfaces.Chunk{}, r.ctx.Err()
}
func (r *blockAfterFirstReader) Close() error { return nil }

func TestRunStreamClientCancelMidStream(t *testing.T) {
	provider := &fakeProvider{streamFn: func(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
		return &blockAfterFirstReader{ctx: ctx}, nil
	}}
	eng, obs := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.RequestTimeout = 5 * time.Second
	})
	w := newSpyWriter()
	w.firstWrite = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- eng.RunStream(ctx, &interfaces.Request{Model: "m"}, 0, w)
	}()
	select {
	case <-w.firstWrite:
	case <-time.After(time.Second):
		t.Fatal("no first chunk written")
	}
	cancel()
	select {
	case err := <-done:
		var streamErr *StreamError
		if !errors.As(err, &streamErr) || !streamErr.Committed {
			t.Fatalf("RunStream() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RunStream did not return after cancel")
	}
	outcome := obs.lastOutcome()
	if outcome.StatusCode != 499 || !outcome.ClientClosed || outcome.ErrorKind != interfaces.ErrorCanceled {
		t.Fatalf("outcome = %+v", outcome)
	}
	if strings.Contains(w.body.String(), `"error"`) {
		t.Fatalf("canceled client should not receive error event: %q", w.body.String())
	}
	if eng.Inflight() != 0 {
		t.Fatalf("Inflight() = %d, want 0", eng.Inflight())
	}
}

func TestChaos1000Streams20PercentDisconnect(t *testing.T) {
	const (
		totalStreams    = 1000
		chunksPerStream = 20
	)
	provider := &fakeProvider{streamFn: func(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
		var firstSignal chan struct{}
		if ch, ok := ctx.Value(chaosFirstChunkKey{}).(chan struct{}); ok {
			firstSignal = ch
		}
		return &chaosReader{ctx: ctx, remaining: chunksPerStream, delay: 75 * time.Microsecond, firstSignal: firstSignal}, nil
	}}
	eng, obs := newEngine(t, fakeResolver{"m": provider}, func(o *Options) {
		o.MaxInflight = totalStreams
		o.RequestTimeout = 5 * time.Second
		o.QueueWaitTimeout = 5 * time.Second
	})

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	baselineGoroutines := runtime.NumGoroutine()

	rng := rand.New(rand.NewSource(42))
	type job struct {
		cancel   bool
		delay    time.Duration
		baseCtx  context.Context
		cancelFn context.CancelFunc
		firstCh  chan struct{}
	}
	jobs := make([]job, totalStreams)
	for i := range jobs {
		if i%5 == 0 {
			ctx, cancel := context.WithCancel(context.Background())
			firstCh := make(chan struct{})
			ctx = context.WithValue(ctx, chaosFirstChunkKey{}, firstCh)
			jobs[i] = job{cancel: true, delay: 20*time.Microsecond + time.Duration(rng.Intn(200))*time.Microsecond, baseCtx: ctx, cancelFn: cancel, firstCh: firstCh}
		} else {
			jobs[i] = job{baseCtx: context.Background()}
		}
	}

	var wg sync.WaitGroup
	var completed atomic.Int32
	for i := 0; i < totalStreams; i++ {
		j := jobs[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if j.cancelFn != nil {
					j.cancelFn()
				}
			}()
			if j.cancel {
				go func() {
					<-j.firstCh
					time.Sleep(j.delay)
					j.cancelFn()
				}()
			}
			_ = eng.RunStream(j.baseCtx, &interfaces.Request{Model: "m"}, 0, &sinkWriter{header: make(http.Header)})
			completed.Add(1)
		}()
	}
	wg.Wait()
	if completed.Load() != totalStreams {
		t.Fatalf("completed = %d, want %d", completed.Load(), totalStreams)
	}
	if got := eng.Inflight(); got != 0 {
		t.Fatalf("Inflight() = %d, want 0", got)
	}

	var afterGoroutines int
	deadline := time.Now().Add(time.Second)
	for {
		afterGoroutines = runtime.NumGoroutine()
		if afterGoroutines <= baselineGoroutines+2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: before=%d after=%d", baselineGoroutines, afterGoroutines)
		}
		time.Sleep(10 * time.Millisecond)
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if after.HeapAlloc > before.HeapAlloc+64<<20 {
		t.Fatalf("heap grew beyond bound: before=%d after=%d", before.HeapAlloc, after.HeapAlloc)
	}
	if obs.inc != totalStreams || obs.dec != totalStreams {
		t.Fatalf("observer inc=%d dec=%d, want %d", obs.inc, obs.dec, totalStreams)
	}
}

type chaosFirstChunkKey struct{}

type chaosReader struct {
	ctx         context.Context
	remaining   int
	delay       time.Duration
	index       int
	firstSignal chan struct{}
}

func (r *chaosReader) Next() (interfaces.Chunk, error) {
	if r.index >= r.remaining {
		return interfaces.Chunk{}, io.EOF
	}
	if r.index > 0 {
		timer := time.NewTimer(r.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.ctx.Done():
			return interfaces.Chunk{}, r.ctx.Err()
		}
	}
	chunk := interfaces.Chunk{ID: "c1", Model: "m", Content: "x"}
	if r.index == r.remaining-1 {
		chunk.Usage = &interfaces.Usage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2}
	}
	if r.index == 0 && r.firstSignal != nil {
		close(r.firstSignal)
	}
	r.index++
	return chunk, nil
}
func (r *chaosReader) Close() error { return nil }

type sinkWriter struct {
	header http.Header
	status int
}

func (w *sinkWriter) Header() http.Header         { return w.header }
func (w *sinkWriter) WriteHeader(status int)      { w.status = status }
func (w *sinkWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *sinkWriter) Flush()                      {}
