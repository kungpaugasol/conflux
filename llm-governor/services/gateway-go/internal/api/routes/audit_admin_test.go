package routes

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/handlers"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/middleware"
)

type stubAuditAdmin struct {
	status handlers.AuditStatusResponse
}

func (s *stubAuditAdmin) AuditStatus(_ context.Context, tenant string) (handlers.AuditStatusResponse, error) {
	res := s.status
	res.Tenant = tenant
	return res, nil
}

func TestAdminAuditStatusRequiresAdminScopeAndReturnsStatus(t *testing.T) {
	const adminKey = "admin-audit-key"
	verifiedAt := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	cpTime := verifiedAt.Add(-time.Minute)
	cpSeq := int64(12)
	stub := &stubAuditAdmin{status: handlers.AuditStatusResponse{
		HeadSeq:            14,
		LastCheckpointTime: &cpTime,
		LastCheckpointSeq:  &cpSeq,
		LastVerification: &handlers.AuditVerificationStatus{
			VerifiedAt: verifiedAt, Passed: true,
		},
	}}
	auth := middleware.NewAdminAuthenticator([][32]byte{sha256.Sum256([]byte(adminKey))})
	handler := New(Options{
		Logger:     slog.New(slog.NewJSONHandler(io.Discard, nil)),
		AuditAdmin: stub,
		AdminAuth:  auth,
	})

	// No credential is rejected.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/audit/status?tenant=tenant-a", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", rec.Code)
	}

	// Missing tenant is a bad request for an authenticated admin.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/admin/audit/status", nil)
	req.Header.Set("Authorization", "Bearer "+adminKey)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing tenant status = %d, want 400", rec.Code)
	}

	// Admin scope returns head seq, last checkpoint time, and last verification.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/admin/audit/status?tenant=tenant-a", nil)
	req.Header.Set("Authorization", "Bearer "+adminKey)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin status = %d body=%s", rec.Code, rec.Body.String())
	}
	var body handlers.AuditStatusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Tenant != "tenant-a" || body.HeadSeq != 14 || body.LastCheckpointTime == nil || !body.LastCheckpointTime.Equal(cpTime) || body.LastVerification == nil || !body.LastVerification.Passed {
		t.Fatalf("audit status body = %+v", body)
	}
}
