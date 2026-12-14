package engine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func (e *Engine) runGoverned(ctx context.Context, req *interfaces.Request, clientTimeout time.Duration) (*interfaces.Response, error) {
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

	if err := e.acquire(reqCtx); err != nil {
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return nil, err
	}
	defer e.releaseSlot()

	attempt, err := e.governance.Begin(reqCtx, req)
	if err != nil {
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return nil, err
	}
	current := attempt
	defer func() {
		if current != nil {
			current.Release()
		}
	}()
	if resp, ok := cachedResponseOf(current); ok {
		if resp.Model != "" {
			outcome.Model = resp.Model
		}
		outcome.Usage = resp.Usage
		current.Settle(resp.Usage, nil, false)
		completeCache(current, resp)
		finish(nil, http.StatusOK, false)
		return resp, nil
	}
	for {
		if current == nil {
			err := &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Message: "governance returned nil attempt"}
			status, clientClosed := outcomeStatus(reqCtx, err)
			finish(err, status, clientClosed)
			return nil, err
		}
		model := current.Model()
		callReq := *req
		callReq.Model = model
		provider, err := e.resolver.ProviderForModel(model)
		if err != nil {
			if next, ok, nextErr := current.Next(reqCtx, err); ok {
				current = next
				continue
			} else if nextErr != nil {
				err = nextErr
			}
			status, clientClosed := outcomeStatus(reqCtx, err)
			current.Settle(interfaces.Usage{}, err, clientClosed)
			finish(err, status, clientClosed)
			return nil, err
		}
		outcome.Model = model
		outcome.Provider = provider.Name()
		providerStart := time.Now()
		resp, err := provider.Execute(reqCtx, &callReq)
		e.recordProviderDuration(reqCtx, providerStart)
		if err != nil {
			var pe *interfaces.ProviderError
			if !errors.As(err, &pe) && !errors.Is(err, ErrQueueTimeout) {
				err = interfaces.NormalizeError(reqCtx, err)
			}
			if next, ok, nextErr := current.Next(reqCtx, err); ok {
				current = next
				continue
			} else if nextErr != nil {
				err = nextErr
			}
			status, clientClosed := outcomeStatus(reqCtx, err)
			current.Settle(interfaces.Usage{}, err, clientClosed)
			finish(err, status, clientClosed)
			return nil, err
		}
		outcome.Usage = resp.Usage
		current.Settle(resp.Usage, nil, false)
		completeCache(current, resp)
		finish(nil, http.StatusOK, false)
		return resp, nil
	}
}

func (e *Engine) runStreamGoverned(ctx context.Context, req *interfaces.Request, clientTimeout time.Duration, w StreamWriter) error {
	if req == nil {
		req = &interfaces.Request{}
	}
	if w == nil {
		return &StreamError{Err: &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Message: "stream writer is nil"}}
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

	if err := e.acquire(reqCtx); err != nil {
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return &StreamError{Err: err}
	}
	defer e.releaseSlot()

	attempt, err := e.governance.Begin(reqCtx, req)
	if err != nil {
		status, clientClosed := outcomeStatus(reqCtx, err)
		finish(err, status, clientClosed)
		return &StreamError{Err: err}
	}
	current := attempt
	defer func() {
		if current != nil {
			current.Release()
		}
	}()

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

	if resp, ok := cachedResponseOf(current); ok {
		commit()
		model := resp.Model
		if model == "" {
			model = current.Model()
		}
		role := resp.Role
		if role == "" {
			role = "assistant"
		}
		finishReason := resp.FinishReason
		if finishReason == "" {
			finishReason = "stop"
		}
		contentChunk := interfaces.Chunk{
			ID:           resp.ID,
			Object:       "chat.completion.chunk",
			Created:      resp.Created,
			Model:        model,
			Role:         role,
			Content:      resp.Content,
			FinishReason: finishReason,
		}
		if writeErr := e.writeChunkEvent(w, buf, contentChunk, model); writeErr != nil {
			outcome.ClientClosed = true
			current.Settle(resp.Usage, writeErr, true)
			finish(writeErr, 499, true)
			return &StreamError{Err: writeErr, Committed: true}
		}
		if firstChunkAt.IsZero() {
			firstChunkAt = time.Now()
		}
		outcome.ChunkCount++
		usage := resp.Usage
		usageChunk := interfaces.Chunk{
			ID:      resp.ID,
			Object:  "chat.completion.chunk",
			Created: resp.Created,
			Model:   model,
			Usage:   &usage,
		}
		if writeErr := e.writeChunkEvent(w, buf, usageChunk, model); writeErr != nil {
			outcome.ClientClosed = true
			current.Settle(resp.Usage, writeErr, true)
			finish(writeErr, 499, true)
			return &StreamError{Err: writeErr, Committed: true}
		}
		outcome.ChunkCount++
		if writeErr := e.writeDone(w, buf); writeErr != nil {
			outcome.ClientClosed = true
			current.Settle(resp.Usage, writeErr, true)
			finish(writeErr, 499, true)
			return &StreamError{Err: writeErr, Committed: true}
		}
		outcome.Usage = resp.Usage
		outcome.Model = model
		current.Settle(resp.Usage, nil, false)
		finish(nil, http.StatusOK, false)
		return nil
	}

	var stream interfaces.StreamReader
	defer func() {
		if stream != nil {
			_ = stream.Close()
		}
	}()

attemptLoop:
	for {
		if current == nil {
			err := &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Message: "governance returned nil attempt"}
			status, clientClosed := outcomeStatus(reqCtx, err)
			finish(err, status, clientClosed)
			return &StreamError{Err: err}
		}
		model := current.Model()
		callReq := *req
		callReq.Model = model
		provider, err := e.resolver.ProviderForModel(model)
		if err != nil {
			if next, ok, nextErr := current.Next(reqCtx, err); ok {
				current = next
				continue attemptLoop
			} else if nextErr != nil {
				err = nextErr
			}
			status, clientClosed := outcomeStatus(reqCtx, err)
			current.Settle(interfaces.Usage{}, err, clientClosed)
			finish(err, status, clientClosed)
			return &StreamError{Err: err}
		}
		outcome.Model = model
		outcome.Provider = provider.Name()
		providerStart := time.Now()
		stream, err = provider.Stream(reqCtx, &callReq)
		e.recordProviderDuration(reqCtx, providerStart)
		if err != nil {
			if !errors.As(err, new(*interfaces.ProviderError)) && !errors.Is(err, ErrQueueTimeout) {
				err = interfaces.NormalizeError(reqCtx, err)
			}
			if next, ok, nextErr := current.Next(reqCtx, err); ok {
				current = next
				continue attemptLoop
			} else if nextErr != nil {
				err = nextErr
			}
			status, clientClosed := outcomeStatus(reqCtx, err)
			current.Settle(interfaces.Usage{}, err, clientClosed)
			finish(err, status, clientClosed)
			return &StreamError{Err: err}
		}

		var capture *streamCacheCapture
		if limit := cacheLimitOf(current); limit > 0 {
			capture = &streamCacheCapture{limit: limit}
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
							synthetic.Model = model
						}
						if writeErr := e.writeChunkEvent(w, buf, synthetic, model); writeErr != nil {
							outcome.ClientClosed = true
							current.Settle(outcome.Usage, writeErr, true)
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
						current.Settle(outcome.Usage, writeErr, true)
						finish(writeErr, 499, true)
						return &StreamError{Err: writeErr, Committed: true}
					}
					current.Settle(outcome.Usage, nil, false)
					if capture != nil && !capture.overflow {
						cached := &interfaces.Response{
							ID:           lastID,
							Object:       "chat.completion",
							Created:      lastCreated,
							Model:        lastModel,
							Role:         capture.role,
							Content:      capture.content.String(),
							FinishReason: capture.finishReason,
							Usage:        outcome.Usage,
						}
						if cached.Model == "" {
							cached.Model = model
						}
						completeCache(current, cached)
					}
					finish(nil, http.StatusOK, false)
					return nil
				}

				if !isProviderErr && !errors.Is(nextErr, ErrQueueTimeout) {
					nextErr = interfaces.NormalizeError(reqCtx, nextErr)
				}
				if !committed {
					_ = stream.Close()
					stream = nil
					if next, ok, retryErr := current.Next(reqCtx, nextErr); ok {
						current = next
						usageSeen = false
						firstChunkAt = time.Time{}
						lastID = ""
						lastModel = ""
						lastCreated = 0
						continue attemptLoop
					} else if retryErr != nil {
						nextErr = retryErr
					}
					status, clientClosed := outcomeStatus(reqCtx, nextErr)
					current.Settle(interfaces.Usage{}, nextErr, clientClosed)
					finish(nextErr, status, clientClosed)
					return &StreamError{Err: nextErr}
				}
				status, clientClosed := outcomeStatus(reqCtx, nextErr)
				if !clientClosed {
					e.writeStreamError(w, buf, nextErr)
				}
				if e.logger != nil {
					_, message, _, _ := statusEnvelope(nextErr)
					e.logger.Warn("stream failed after commit",
						"model", model,
						"provider", outcome.Provider,
						"status", status,
						"kind", errorKind(nextErr),
						"message", message,
					)
				}
				current.Settle(outcome.Usage, nextErr, clientClosed)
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
			if capture != nil && !capture.overflow {
				if chunk.Content != "" {
					if capture.content.Len()+len(chunk.Content) > capture.limit {
						capture.overflow = true
						capture.content.Reset()
					} else {
						capture.content.WriteString(chunk.Content)
					}
				}
				if chunk.Role != "" {
					capture.role = chunk.Role
				}
				if chunk.FinishReason != "" {
					capture.finishReason = chunk.FinishReason
				}
			}
			commit()
			if err := e.writeChunkEvent(w, buf, chunk, model); err != nil {
				if e.logger != nil {
					e.logger.Warn("stream client write failed", "model", model, "err", err)
				}
				current.Settle(outcome.Usage, err, true)
				finish(err, 499, true)
				return &StreamError{Err: err, Committed: true}
			}
			if firstChunkAt.IsZero() {
				firstChunkAt = time.Now()
			}
			outcome.ChunkCount++
		}
	}
}

type streamCacheCapture struct {
	content      bytes.Buffer
	limit        int
	overflow     bool
	role         string
	finishReason string
}

func cachedResponseOf(attempt Attempt) (*interfaces.Response, bool) {
	if attempt == nil {
		return nil, false
	}
	hook, ok := attempt.(interface {
		CachedResponse() (*interfaces.Response, bool)
	})
	if !ok {
		return nil, false
	}
	resp, ok := hook.CachedResponse()
	if !ok || resp == nil {
		return nil, false
	}
	return resp, true
}

func cacheLimitOf(attempt Attempt) int {
	if attempt == nil {
		return 0
	}
	hook, ok := attempt.(interface{ CacheLimitBytes() int })
	if !ok {
		return 0
	}
	limit := hook.CacheLimitBytes()
	if limit <= 0 {
		return 0
	}
	return limit
}

func completeCache(attempt Attempt, resp *interfaces.Response) {
	if attempt == nil || resp == nil {
		return
	}
	hook, ok := attempt.(interface{ CompleteCache(*interfaces.Response) })
	if !ok {
		return
	}
	hook.CompleteCache(resp)
}
