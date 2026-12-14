package mock

import (
	"context"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func intPtr(v int) *int { return &v }

func TestExecuteDeterministic(t *testing.T) {
	p := New(Config{Content: "hello world"})
	req := &interfaces.Request{Model: "mock-model"}
	first, err := p.Execute(context.Background(), req)
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	second, err := p.Execute(context.Background(), req)
	if err != nil {
		t.Fatalf("Execute() second error = %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("Execute() not deterministic: %+v vs %+v", first, second)
	}
	if first.Content != "hello world" || first.Model != "mock-model" || first.Role != "assistant" {
		t.Fatalf("unexpected response: %+v", first)
	}
	if first.Usage.TotalTokens != 18 {
		t.Fatalf("usage = %+v", first.Usage)
	}
	if p.Name() != "mock" {
		t.Fatalf("Name() = %q", p.Name())
	}
}

func TestStreamChunksUsageAndEOF(t *testing.T) {
	p := New(Config{Content: "abcdef", ChunkCount: 3})
	stream, err := p.Stream(context.Background(), &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()

	var content string
	var chunkCount int
	var usage *interfaces.Usage
	for {
		chunk, err := stream.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next() error = %v", err)
		}
		chunkCount++
		if chunk.Usage != nil {
			usage = chunk.Usage
			continue
		}
		content += chunk.Content
	}
	if chunkCount != 4 {
		t.Fatalf("chunk count = %d, want 4 (3 content + usage)", chunkCount)
	}
	if content != "abcdef" {
		t.Fatalf("content = %q", content)
	}
	if usage == nil || usage.PromptTokens != 10 || usage.CompletionTokens != 8 {
		t.Fatalf("usage = %+v", usage)
	}
	if _, err := stream.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("Next() after EOF = %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
}

func TestStreamDelay(t *testing.T) {
	p := New(Config{Content: "abcd", ChunkCount: 2, ChunkDelay: 25 * time.Millisecond})
	start := time.Now()
	stream, err := p.Stream(context.Background(), &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	for {
		_, err := stream.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next() error = %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("elapsed = %s, expected inter-chunk delay", elapsed)
	}
}

func TestFaultErrorAfterChunks(t *testing.T) {
	p := New(Config{
		Content:          "abcd",
		ChunkCount:       3,
		ErrorAfterChunks: intPtr(2),
		ErrorKind:        interfaces.ErrorRateLimited,
		ErrorStatus:      429,
		Retryable:        true,
		ErrorMessage:     "boom",
	})
	stream, err := p.Stream(context.Background(), &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	for i := 0; i < 2; i++ {
		if _, err := stream.Next(); err != nil {
			t.Fatalf("Next() #%d error = %v", i+1, err)
		}
	}
	_, err = stream.Next()
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("Next() error = %v, want ProviderError", err)
	}
	if pe.Kind != interfaces.ErrorRateLimited || pe.Status != 429 || !pe.Retryable || pe.Message != "boom" {
		t.Fatalf("ProviderError = %+v", pe)
	}

	_, err = p.Execute(context.Background(), &interfaces.Request{Model: "m"})
	if !errors.As(err, &pe) {
		t.Fatalf("Execute() error = %v, want ProviderError", err)
	}
}

func TestExecuteFaultErrorBeforeChunks(t *testing.T) {
	p := New(Config{ErrorAfterChunks: intPtr(0), ErrorKind: interfaces.ErrorUpstream5xx, ErrorStatus: 500})
	if _, err := p.Execute(context.Background(), &interfaces.Request{Model: "m"}); err == nil {
		t.Fatal("Execute() expected error")
	}
	stream, err := p.Stream(context.Background(), &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	if _, err := stream.Next(); err == nil {
		t.Fatal("Next() expected error")
	}
}

func TestHangUntilContextDone(t *testing.T) {
	p := New(Config{Hang: true})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := p.Execute(ctx, &interfaces.Request{Model: "m"})
		done <- err
	}()

	cancel()
	select {
	case err := <-done:
		var pe *interfaces.ProviderError
		if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorCanceled {
			t.Fatalf("Execute() error = %v, want canceled ProviderError", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Execute() did not stop on context cancellation")
	}

	streamCtx, streamCancel := context.WithCancel(context.Background())
	stream, err := p.Stream(streamCtx, &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	nextDone := make(chan error, 1)
	go func() {
		_, err := stream.Next()
		nextDone <- err
	}()
	streamCancel()
	select {
	case err := <-nextDone:
		var pe *interfaces.ProviderError
		if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorCanceled {
			t.Fatalf("Next() error = %v, want canceled ProviderError", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Next() did not stop on context cancellation")
	}
}

func TestLatencyRespectsContextDeadline(t *testing.T) {
	p := New(Config{Latency: time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := p.Execute(ctx, &interfaces.Request{Model: "m"})
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorTimeout {
		t.Fatalf("Execute() error = %v, want timeout ProviderError", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Execute() took %s, did not honor context deadline", elapsed)
	}
}

func TestStreamCloseUnblocksDelay(t *testing.T) {
	p := New(Config{Content: "ab", ChunkCount: 2, ChunkDelay: time.Second})
	stream, err := p.Stream(context.Background(), &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	if _, err := stream.Next(); err != nil {
		t.Fatalf("first Next() error = %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := stream.Next()
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	_ = stream.Close()
	select {
	case err := <-done:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("Next() after Close() error = %v, want io.EOF", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Next() did not return after Close()")
	}
}
