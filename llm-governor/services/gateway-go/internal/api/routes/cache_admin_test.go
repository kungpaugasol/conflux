package routes

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/middleware"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/invalidation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
)

type stubCacheAdmin struct {
	epoch string
	stats metrics.CacheStats
	calls int
}

func (s *stubCacheAdmin) InvalidateCache(_ context.Context, tenantID string, scope invalidation.Scope, target string) (string, error) {
	s.calls++
	if tenantID == "" {
		return "", invalidation.ErrTenantRequired
	}
	if scope == invalidation.ScopeModel && target == "" {
		return "", invalidation.ErrTargetRequired
	}
	return s.epoch, nil
}

func (s *stubCacheAdmin) CacheStats(tenantID string) metrics.CacheStats {
	s.calls++
	stats := s.stats
	stats.Tenant = tenantID
	return stats
}

func adminRouter(admin *stubCacheAdmin, adminKey string) http.Handler {
	digest := sha256.Sum256([]byte(adminKey))
	auth := middleware.NewAdminAuthenticator([][32]byte{digest})
	return New(Options{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), MaxBodyBytes: 1 << 20,
		CacheAdmin: admin, AdminAuth: auth,
	})
}

func TestAdminCacheRoutesAuthValidationAndStats(t *testing.T) {
	admin := &stubCacheAdmin{epoch: "2", stats: metrics.CacheStats{Hits: 3, Misses: 2, Bypass: 1, SavedCostEstimate: 42, SkipReasons: map[string]int64{"nondeterministic": 2}}}
	router := adminRouter(admin, "admin-secret")

	post := func(key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/admin/cache/invalidate", strings.NewReader(body))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	if rec := post(testAPIKey, `{"tenant":"tenant-a","scope":"all"}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("tenant key status=%d want 401", rec.Code)
	}
	if rec := post("admin-secret", `{"tenant":"","scope":"all"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing tenant status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := post("admin-secret", `{"tenant":"tenant-a","scope":"bogus"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad scope status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := post("admin-secret", `{"tenant":"tenant-a","scope":"model"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing model status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec := post("admin-secret", `{"tenant":"tenant-a","scope":"model","model":"fast"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid invalidate status=%d body=%s", rec.Code, rec.Body.String())
	}
	var inv map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &inv); err != nil || inv["epoch"] != "2" || inv["scope"] != "model" {
		t.Fatalf("invalidate response=%s err=%v", rec.Body.String(), err)
	}

	get := func(key, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	if rec := get(testAPIKey, "/admin/cache/stats?tenant=tenant-a"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("tenant stats status=%d want 401", rec.Code)
	}
	if rec := get("admin-secret", "/admin/cache/stats"); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing tenant stats status=%d", rec.Code)
	}
	statsRec := get("admin-secret", "/admin/cache/stats?tenant=tenant-a")
	if statsRec.Code != http.StatusOK {
		t.Fatalf("stats status=%d body=%s", statsRec.Code, statsRec.Body.String())
	}
	var stats map[string]any
	if err := json.Unmarshal(statsRec.Body.Bytes(), &stats); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"hits", "misses", "bypass", "skip_reasons", "saved_cost_estimate"} {
		if _, ok := stats[field]; !ok {
			t.Fatalf("stats missing %q: %s", field, statsRec.Body.String())
		}
	}
	if stats["saved_cost_estimate"].(float64) != 42 {
		t.Fatalf("saved_cost_estimate=%v want 42", stats["saved_cost_estimate"])
	}
}

func TestAdminCacheRoutesDisabledWithoutKeys(t *testing.T) {
	admin := &stubCacheAdmin{epoch: "2"}
	router := New(Options{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), MaxBodyBytes: 1 << 20,
		CacheAdmin: admin,
	})
	req := httptest.NewRequest(http.MethodPost, "/admin/cache/invalidate", strings.NewReader(`{"tenant":"tenant-a","scope":"all"}`))
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("disabled admin status=%d want 403", rec.Code)
	}
}
