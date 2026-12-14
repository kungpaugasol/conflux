package handlers

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
)

// AuditVerificationStatus is the last stored verification summary.
type AuditVerificationStatus struct {
	VerifiedAt  time.Time `json:"verified_at"`
	Passed      bool      `json:"passed"`
	FirstBadSeq *int64    `json:"first_bad_seq,omitempty"`
	Reason      string    `json:"reason,omitempty"`
}

// AuditStatusResponse is returned by GET /admin/audit/status.
type AuditStatusResponse struct {
	Tenant             string                   `json:"tenant"`
	LedgerMode         string                   `json:"ledger_mode"`
	HeadSeq            int64                    `json:"head_seq"`
	LastCheckpointTime *time.Time               `json:"last_checkpoint_time,omitempty"`
	LastCheckpointSeq  *int64                   `json:"last_checkpoint_seq,omitempty"`
	LastVerification   *AuditVerificationStatus `json:"last_verification,omitempty"`
}

// AuditAdmin is the admin-scope read surface for tamper-evident ledger status.
type AuditAdmin interface {
	AuditStatus(ctx context.Context, tenant string) (AuditStatusResponse, error)
}

// AuditStatus serves GET /admin/audit/status?tenant=.
func AuditStatus(admin AuditAdmin) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if admin == nil {
			apierror.NotFound(w)
			return
		}
		tenant := strings.TrimSpace(r.URL.Query().Get("tenant"))
		if tenant == "" {
			apierror.BadRequest(w, "tenant query parameter is required", "invalid_request")
			return
		}
		status, err := admin.AuditStatus(r.Context(), tenant)
		if err != nil {
			apierror.Write(w, http.StatusServiceUnavailable, "audit status unavailable", "server_error", "audit_status_unavailable")
			return
		}
		if status.LedgerMode == "" {
			status.LedgerMode = "tamper-evident"
		}
		writeJSON(w, http.StatusOK, status)
	}
}
