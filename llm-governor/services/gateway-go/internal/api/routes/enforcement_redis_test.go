package routes

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
)

func TestGovernanceRedisBudgetDownFailsClosedZeroProviderCalls(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "ok"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "ok"})}
	store, err := budgets.NewRedisBudgetStore(map[string]budgets.Limits{
		"tenant-a": defaultBudget(),
	}, budgets.RedisBudgetOptions{
		Addr:            "127.0.0.1:1",
		KeyPrefix:       "test:routes:budget:down:" + time.Now().Format("150405.000000000") + ":",
		OpTimeout:       30 * time.Millisecond,
		SweeperInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	h := newGovHarness(t, harnessConfig{
		providers:   defaultProviders(fast, cheap, nil),
		budgetStore: store,
	})
	rec := chatRequest(t, h.handler,
		`{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`,
		testAPIKey, nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d want=503 body=%s", rec.Code, rec.Body.String())
	}
	code, errType := errorCode(t, rec.Body.Bytes())
	if code != "budget_unavailable" || errType != "server_error" {
		t.Fatalf("code=%q type=%q body=%s", code, errType, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "127.0.0.1") {
		t.Fatalf("backend address leaked to client: %s", rec.Body.String())
	}
	if fast.execute.Load() != 0 || fast.stream.Load() != 0 || cheap.execute.Load() != 0 || cheap.stream.Load() != 0 {
		t.Fatalf("provider called without budget: fast=%d/%d cheap=%d/%d",
			fast.execute.Load(), fast.stream.Load(), cheap.execute.Load(), cheap.stream.Load())
	}
}
