package exact

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func requestWithParams(raw map[string]json.RawMessage, temp *float64) *interfaces.Request {
	return &interfaces.Request{
		Model:    "standard",
		Messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}},
		Params:   interfaces.Params{Temperature: temp},
		Raw:      raw,
	}
}

func TestEvaluateTemperatureRules(t *testing.T) {
	tenant := TenantPolicy{Enabled: true}
	if decision := Evaluate(requestWithParams(nil, floatPtr(0)), tenant, "", time.Minute, 1024); !decision.Cacheable || !decision.Lookup || !decision.Populate {
		t.Fatalf("temperature 0 decision = %+v", decision)
	}
	if decision := Evaluate(requestWithParams(nil, floatPtr(0.5)), tenant, "", time.Minute, 1024); decision.Cacheable {
		t.Fatalf("temperature 0.5 should skip: %+v", decision)
	}
	if decision := Evaluate(requestWithParams(nil, nil), tenant, "", time.Minute, 1024); decision.Cacheable {
		t.Fatalf("absent temperature should skip: %+v", decision)
	}
	tenant.NonDeterministic = true
	if decision := Evaluate(requestWithParams(nil, floatPtr(0.9)), tenant, "", time.Minute, 1024); !decision.Cacheable {
		t.Fatalf("nondeterministic opt-in should cache: %+v", decision)
	}
}

func TestEvaluateToolsRules(t *testing.T) {
	toolsRaw := map[string]json.RawMessage{"tools": json.RawMessage(`[{"type":"function","function":{"name":"f"}}]`)}
	if decision := Evaluate(requestWithParams(toolsRaw, floatPtr(0)), TenantPolicy{Enabled: true}, "", time.Minute, 1024); decision.Cacheable {
		t.Fatalf("tools should skip: %+v", decision)
	}
	if decision := Evaluate(requestWithParams(toolsRaw, floatPtr(0)), TenantPolicy{Enabled: true, AllowTools: true}, "", time.Minute, 1024); !decision.Cacheable {
		t.Fatalf("tools opt-in should cache: %+v", decision)
	}
	emptyTools := map[string]json.RawMessage{"tools": json.RawMessage(`[]`), "functions": json.RawMessage(`null`)}
	if decision := Evaluate(requestWithParams(emptyTools, floatPtr(0)), TenantPolicy{Enabled: true}, "", time.Minute, 1024); !decision.Cacheable {
		t.Fatalf("empty tools should cache: %+v", decision)
	}
	messageTool := &interfaces.Request{
		Messages: []interfaces.Message{{Role: "tool", Content: json.RawMessage(`"result"`)}},
		Params:   interfaces.Params{Temperature: floatPtr(0)},
	}
	if decision := Evaluate(messageTool, TenantPolicy{Enabled: true}, "", time.Minute, 1024); decision.Cacheable {
		t.Fatalf("tool message should skip: %+v", decision)
	}
	assistantCall := &interfaces.Request{
		Messages: []interfaces.Message{{Role: "assistant", Content: json.RawMessage(`null`), Extra: map[string]json.RawMessage{"tool_calls": json.RawMessage(`[{"id":"1"}]`)}}},
		Params:   interfaces.Params{Temperature: floatPtr(0)},
	}
	if decision := Evaluate(assistantCall, TenantPolicy{Enabled: true}, "", time.Minute, 1024); decision.Cacheable {
		t.Fatalf("assistant tool_calls should skip: %+v", decision)
	}
}

func TestEvaluateNRules(t *testing.T) {
	if decision := Evaluate(requestWithParams(map[string]json.RawMessage{"n": json.RawMessage(`2`)}, floatPtr(0)), TenantPolicy{Enabled: true}, "", time.Minute, 1024); decision.Cacheable {
		t.Fatalf("n>1 should skip: %+v", decision)
	}
	if decision := Evaluate(requestWithParams(map[string]json.RawMessage{"n": json.RawMessage(`1`)}, floatPtr(0)), TenantPolicy{Enabled: true}, "", time.Minute, 1024); !decision.Cacheable {
		t.Fatalf("n=1 should cache: %+v", decision)
	}
}

func TestEvaluateHeadersAndTTL(t *testing.T) {
	tenant := TenantPolicy{Enabled: true, TTL: 90 * time.Second}
	bypass := Evaluate(requestWithParams(nil, floatPtr(0)), tenant, "bypass", time.Minute, 1024)
	if bypass.Cacheable || !bypass.Bypass || bypass.Lookup || bypass.Populate {
		t.Fatalf("bypass decision = %+v", bypass)
	}
	refresh := Evaluate(requestWithParams(nil, floatPtr(0)), tenant, "refresh", time.Minute, 1024)
	if !refresh.Cacheable || !refresh.Refresh || refresh.Lookup || !refresh.Populate || refresh.TTL != 90*time.Second {
		t.Fatalf("refresh decision = %+v", refresh)
	}
	normal := Evaluate(requestWithParams(nil, floatPtr(0)), tenant, "", time.Minute, 1024)
	if normal.TTL != 90*time.Second {
		t.Fatalf("tenant TTL override = %s", normal.TTL)
	}
	disabled := Evaluate(requestWithParams(nil, floatPtr(0)), TenantPolicy{Enabled: false}, "", time.Minute, 1024)
	if disabled.Cacheable {
		t.Fatalf("disabled tenant should skip: %+v", disabled)
	}
}

func TestCacheableFinish(t *testing.T) {
	for _, reason := range []string{"stop", "tool_calls", ""} {
		if !CacheableFinish(reason) {
			t.Fatalf("finish reason %q should be cacheable", reason)
		}
	}
	for _, reason := range []string{"length", "max_tokens", "content_filter", "error", "cancelled", "canceled"} {
		if CacheableFinish(reason) {
			t.Fatalf("finish reason %q must not be cacheable", reason)
		}
	}
}
