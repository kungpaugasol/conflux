package metadata

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestExtractWorkflowHeaders(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	r.Header.Set(HeaderWorkflowID, "wf-1")
	r.Header.Set(HeaderTaskID, "task-1")
	r.Header.Set(HeaderAgentID, "agent-1")
	r.Header.Set(HeaderParentExecutionID, "parent-1")
	r.Header.Set(HeaderExecutionID, "exec-1")
	meta, err := Extract(r, RequestFacts{Model: "fast", MessageCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !meta.HasWorkflowHeaders || meta.WorkflowID != "wf-1" || meta.TaskID != "task-1" ||
		meta.AgentID != "agent-1" || meta.ParentExecutionID != "parent-1" || meta.ExecutionID != "exec-1" {
		t.Fatalf("workflow headers not extracted: %+v", meta)
	}
}

func TestExtractAbsentWorkflowHeadersUnchanged(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	r.Header.Set(HeaderRequestID, "req-1")
	meta, err := Extract(r, RequestFacts{Model: "fast", MessageCount: 2})
	if err != nil {
		t.Fatal(err)
	}
	if meta.HasWorkflowHeaders || meta.WorkflowID != "" || meta.TaskID != "" || meta.AgentID != "" ||
		meta.ParentExecutionID != "" || meta.ExecutionID != "" || len(meta.MessageHashes) != 0 {
		t.Fatalf("header-absent metadata changed: %+v", meta)
	}
	if meta.RequestID != "req-1" || meta.Model != "fast" || meta.MessageCount != 2 {
		t.Fatalf("baseline fields changed: %+v", meta)
	}
}

func TestExtractRejectsInvalidOrOversizedWorkflowHeaders(t *testing.T) {
	cases := map[string]string{
		HeaderWorkflowID:        strings.Repeat("w", MaxMetadataFieldLen+1),
		HeaderTaskID:            "task\ninjected",
		HeaderAgentID:           "agent;rm",
		HeaderExecutionID:       "exec with space",
		HeaderParentExecutionID: "parent/evil",
	}
	for header, value := range cases {
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		r.Header.Set(header, value)
		if _, err := Extract(r, RequestFacts{Model: "fast"}); err == nil {
			t.Fatalf("expected error for %s=%q", header, value)
		}
	}
}

func TestHasherPerTenantHMACAndTokenEstimate(t *testing.T) {
	secret := []byte("unit-test-master-secret")
	h := NewHasher(secret)
	msg := []byte("SENTINEL-PROMPT-CONTENT-" + strings.Repeat("x", 100))
	hashesA, inputA := h.HashMessages("tenant-a", []MessageInput{{Role: "user", Content: msg}})
	hashesA2, inputA2 := h.HashMessages("tenant-a", []MessageInput{{Role: "user", Content: msg}})
	hashesB, _ := h.HashMessages("tenant-b", []MessageInput{{Role: "user", Content: msg}})
	if len(hashesA) != 1 || len(hashesA[0].Hash) != 64 {
		t.Fatalf("unexpected hashes: %+v", hashesA)
	}
	if hashesA[0].Hash != hashesA2[0].Hash || inputA != inputA2 {
		t.Fatal("hash not deterministic")
	}
	if hashesA[0].Hash == hashesB[0].Hash || inputA == inputA2 && hashesA[0].Hash == hashesB[0].Hash {
		t.Fatal("hashes not tenant isolated")
	}
	bare := sha256.Sum256(msg)
	if hashesA[0].Hash == hex.EncodeToString(bare[:]) {
		t.Fatal("used bare SHA-256 instead of HMAC")
	}
	tenantKey := h.TenantKey("tenant-a")
	mac := hmac.New(sha256.New, tenantKey)
	var lenBuf [8]byte
	n := uint64(len("user"))
	for i := 7; i >= 0; i-- {
		lenBuf[i] = byte(n)
		n >>= 8
	}
	mac.Write(lenBuf[:])
	mac.Write([]byte("user"))
	n = uint64(len(msg))
	for i := 7; i >= 0; i-- {
		lenBuf[i] = byte(n)
		n >>= 8
	}
	mac.Write(lenBuf[:])
	mac.Write(msg)
	if hashesA[0].Hash != hex.EncodeToString(mac.Sum(nil)) {
		t.Fatal("hash does not match expected HMAC construction")
	}
	if hashesA[0].Tokens <= 0 {
		t.Fatalf("expected positive token estimate: %+v", hashesA[0])
	}
	if strings.Contains(hashesA[0].Hash, "SENTINEL") || strings.Contains(inputA, "SENTINEL") {
		t.Fatal("content leaked into hash output")
	}
	other := NewHasher([]byte("different-master-secret"))
	hashesOther, _ := other.HashMessages("tenant-a", []MessageInput{{Role: "user", Content: msg}})
	if hashesOther[0].Hash == hashesA[0].Hash {
		t.Fatal("hash independent of master secret")
	}
}
