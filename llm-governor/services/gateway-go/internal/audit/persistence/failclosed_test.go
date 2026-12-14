package persistence_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

func chatBody(stream bool) string {
	if stream {
		return `{"model":"standard","messages":[{"role":"user","content":"hi"}],"stream":true}`
	}
	return `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
}

func buildReq(stream bool) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(chatBody(stream)))
	req.Header.Set("Authorization", "Bearer "+testKey)
	req.Header.Set("Content-Type", "application/json")
	return req
}

func assertSingleErrorEnvelope(t *testing.T, w *countWriter) {
	t.Helper()
	if w.headerCalls != 1 {
		t.Fatalf("WriteHeader calls = %d, want 1", w.headerCalls)
	}
	if w.status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 body=%s", w.status, string(w.buf))
	}
	if ct := w.header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type = %q", ct)
	}
	dec := json.NewDecoder(strings.NewReader(string(w.buf)))
	var env struct {
		Error struct {
			Code string `json:"code"`
			Type string `json:"type"`
		} `json:"error"`
	}
	if err := dec.Decode(&env); err != nil {
		t.Fatalf("decode envelope: %v body=%s", err, string(w.buf))
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		t.Fatalf("response body written more than once: %q err=%v", string(w.buf), err)
	}
	if env.Error.Code != "audit_unavailable" {
		t.Fatalf("error code = %q body=%s", env.Error.Code, string(w.buf))
	}
}

func TestFailClosedRejectsNonStreamAndStreamBeforeProviderWithSingleResponse(t *testing.T) {
	h := newHarness(t, harnessOpts{failureMode: events.FailureFailClosed, queueSize: 16, walMax: 4096})
	// Fill the WAL exactly to its configured bound.
	if _, err := h.wal.Append(make([]byte, 4096-8)); err != nil {
		t.Fatalf("fill WAL: %v", err)
	}
	for _, stream := range []bool{false, true} {
		name := "non-stream"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			w := newCountWriter()
			h.handler.ServeHTTP(w, buildReq(stream))
			assertSingleErrorEnvelope(t, w)
		})
	}
	if h.provider.execute.Load() != 0 || h.provider.stream.Load() != 0 {
		t.Fatalf("fail_closed called provider: execute=%d stream=%d", h.provider.execute.Load(), h.provider.stream.Load())
	}
	_ = h.sink.Close()
}

func TestDegradeModeContinuesWhenWalFull(t *testing.T) {
	h := newHarness(t, harnessOpts{failureMode: events.FailureDegrade, queueSize: 16, walMax: 4096})
	if _, err := h.wal.Append(make([]byte, 4096-8)); err != nil {
		t.Fatal(err)
	}
	w := newCountWriter()
	h.handler.ServeHTTP(w, buildReq(false))
	if w.status != http.StatusOK {
		t.Fatalf("degrade status = %d body=%s", w.status, string(w.buf))
	}
	if h.provider.execute.Load() != 1 {
		t.Fatalf("degrade provider calls = %d, want 1", h.provider.execute.Load())
	}
	if err := h.sink.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.sink.Dropped("wal_full") == 0 {
		t.Fatalf("expected audit_events_dropped_total wal_full increment, drops=%v", h.sink.TotalDropped())
	}
	_ = h.sink.Close()
}

func TestAuditFailureAfterFirstStreamedByteFinishesAndRecordsGap(t *testing.T) {
	var streamCalls atomic.Int32
	var h *harness
	var fillErr atomic.Value
	h = newHarness(t, harnessOpts{
		failureMode: events.FailureFailClosed,
		queueSize:   64,
		walMax:      16 << 10,
		streamFn: func(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
			streamCalls.Add(1)
			return &fillerReader{
				content: "streamed",
				after: func() {
					remaining := h.wal.MaxBytes() - h.wal.Bytes()
					if remaining > 8 {
						if _, err := h.wal.Append(make([]byte, remaining-8)); err != nil {
							fillErr.Store(err.Error())
						}
					}
				},
			}, nil
		},
	})
	w := newCountWriter()
	h.handler.ServeHTTP(w, buildReq(true))
	if w.status != http.StatusOK {
		t.Fatalf("stream status = %d body=%s", w.status, string(w.buf))
	}
	body := string(w.buf)
	if !strings.Contains(body, "streamed") || !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("stream did not complete: %s", body)
	}
	if strings.Contains(body, "audit_unavailable") {
		t.Fatalf("rejected after first byte: %s", body)
	}
	if streamCalls.Load() != 1 {
		t.Fatalf("stream calls = %d", streamCalls.Load())
	}
	deadline := time.Now().Add(time.Second)
	for h.sink.AuditGapTotal() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("audit_gap_total not incremented")
		}
		time.Sleep(5 * time.Millisecond)
	}
	_ = h.sink.Close()
}

func TestSentinelNotRecordedInWALOrDBAndRoutingReplayInputsStored(t *testing.T) {
	const promptSentinel = "SENTINEL_PROMPT_CONTENT_8f2a"
	const responseSentinel = "SENTINEL_RESPONSE_CONTENT_9c1b"
	h := newHarness(t, harnessOpts{content: responseSentinel})
	body := `{"model":"standard","messages":[{"role":"user","content":"` + promptSentinel + `"}],"max_tokens":16}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testKey)
	req.Header.Set("X-Request-ID", "req-sentinel")
	w := newCountWriter()
	h.handler.ServeHTTP(w, req)
	if w.status != http.StatusOK {
		t.Fatalf("status = %d body=%s", w.status, string(w.buf))
	}
	if _, err := h.pipe.InvalidateCache(context.Background(), "tenant-a", "all", ""); err != nil {
		t.Fatalf("invalidate cache: %v", err)
	}
	if err := h.sink.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	recs, err := events.ReadWALRecords(h.wal.Dir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) == 0 {
		t.Fatal("no events in WAL")
	}
	var foundRouting, foundAdmin bool
	for _, rec := range recs {
		raw := string(rec.Payload)
		for _, sentinel := range []string{promptSentinel, responseSentinel, testKey, "Authorization", "Bearer"} {
			if strings.Contains(raw, sentinel) {
				t.Fatalf("sentinel %q leaked into WAL event: %s", sentinel, raw)
			}
		}
		if rec.Event.EventType == events.EventTypeRoutingDecision {
			foundRouting = true
			ri := rec.Event.RoutingInputs
			if ri == nil {
				t.Fatal("routing event missing routing_inputs")
			}
			if ri.PolicyVersion == "" || ri.PricingVersion == "" || ri.FeatureSchemaVersion == 0 ||
				ri.RouterConfigVersion == "" || ri.PolicyConfigSHA256 == "" || ri.PricingConfigSHA256 == "" {
				t.Fatalf("routing inputs missing versions: %+v", ri)
			}
			if len(ri.Candidates) == 0 || ri.Candidates[0].BreakerState == "" {
				t.Fatalf("routing inputs missing candidates/breaker state: %+v", ri)
			}
			if ri.Features.MessageCount == 0 {
				t.Fatalf("routing inputs missing features: %+v", ri.Features)
			}
		}
		if rec.Event.EventType == events.EventTypeAdminCache {
			foundAdmin = true
			if rec.Event.Admin == nil || rec.Event.Admin.Action != "cache_invalidate" {
				t.Fatalf("admin event missing action: %+v", rec.Event.Admin)
			}
		}
	}
	if !foundRouting {
		t.Fatal("routing.decision event not found")
	}
	if !foundAdmin {
		t.Fatal("admin.cache_invalidate event not found")
	}
	// Raw WAL bytes scan.
	files, _ := filepathGlob(h.wal.Dir())
	for _, path := range files {
		data, err := osReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, sentinel := range []string{promptSentinel, responseSentinel, testKey, "Authorization"} {
			if strings.Contains(string(data), sentinel) {
				t.Fatalf("sentinel %q leaked into WAL bytes %s", sentinel, path)
			}
		}
	}
	_ = h.sink.Close()
}
