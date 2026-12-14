package exact

import (
	"encoding/json"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func baseKeyInput() KeyInput {
	return KeyInput{
		TenantID:       "tenant-a",
		CacheEpoch:     "1",
		RequestedModel: "standard",
		PolicyVersion:  "policy-v1",
		Params: map[string]json.RawMessage{
			"temperature":       json.RawMessage(`0`),
			"top_p":             json.RawMessage(`0.9`),
			"max_tokens":        json.RawMessage(`16`),
			"seed":              json.RawMessage(`1`),
			"stop":              json.RawMessage(`["END"]`),
			"response_format":   json.RawMessage(`{"type":"json_object"}`),
			"tools":             json.RawMessage(`[{"type":"function","function":{"name":"f"}}]`),
			"tool_choice":       json.RawMessage(`"auto"`),
			"n":                 json.RawMessage(`1`),
			"frequency_penalty": json.RawMessage(`0`),
			"presence_penalty":  json.RawMessage(`0`),
			"logit_bias":        json.RawMessage(`{"42":2}`),
			"unknown_vendor":    json.RawMessage(`{"x":"y"}`),
		},
		Messages: []Message{
			{Role: "system", Content: json.RawMessage(`"be nice"`)},
			{Role: "user", Content: json.RawMessage(`"hello"`), Extra: map[string]json.RawMessage{"name": json.RawMessage(`"u"`)}},
		},
	}
}

func TestBuildKeyDeterministic(t *testing.T) {
	input := baseKeyInput()
	first, err := BuildKey(input)
	if err != nil {
		t.Fatal(err)
	}
	reversed := make(map[string]json.RawMessage, len(input.Params))
	for key, value := range input.Params {
		reversed[key] = value
	}
	input.Params = reversed
	second, err := BuildKey(input)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("key deterministic mismatch: %s vs %s", first, second)
	}
	if len(first) != 64 {
		t.Fatalf("key length = %d, want 64", len(first))
	}
}

func TestBuildKeyWhitespaceInsensitiveJSON(t *testing.T) {
	a := baseKeyInput()
	b := baseKeyInput()
	b.Params["response_format"] = json.RawMessage(` { "type" : "json_object" } `)
	b.Messages[1].Content = json.RawMessage(` "hello" `)
	keyA, err := BuildKey(a)
	if err != nil {
		t.Fatal(err)
	}
	keyB, err := BuildKey(b)
	if err != nil {
		t.Fatal(err)
	}
	if keyA != keyB {
		t.Fatal("JSON-semantic whitespace should not change key")
	}
	c := baseKeyInput()
	c.Messages[1].Content = json.RawMessage(`" hello"`)
	keyC, err := BuildKey(c)
	if err != nil {
		t.Fatal(err)
	}
	if keyA == keyC {
		t.Fatal("string whitespace must change key")
	}
}

func TestBuildKeyParamSensitivity(t *testing.T) {
	base := baseKeyInput()
	baseKey, err := BuildKey(base)
	if err != nil {
		t.Fatal(err)
	}
	for key := range base.Params {
		mutated := baseKeyInput()
		switch key {
		case "temperature":
			mutated.Params[key] = json.RawMessage(`0.5`)
		case "top_p":
			mutated.Params[key] = json.RawMessage(`0.8`)
		case "max_tokens":
			mutated.Params[key] = json.RawMessage(`17`)
		case "seed":
			mutated.Params[key] = json.RawMessage(`2`)
		case "stop":
			mutated.Params[key] = json.RawMessage(`["STOP"]`)
		case "response_format":
			mutated.Params[key] = json.RawMessage(`{"type":"text"}`)
		case "tools":
			mutated.Params[key] = json.RawMessage(`[{"type":"function","function":{"name":"g"}}]`)
		case "tool_choice":
			mutated.Params[key] = json.RawMessage(`"none"`)
		case "n":
			mutated.Params[key] = json.RawMessage(`2`)
		case "frequency_penalty":
			mutated.Params[key] = json.RawMessage(`0.1`)
		case "presence_penalty":
			mutated.Params[key] = json.RawMessage(`0.2`)
		case "logit_bias":
			mutated.Params[key] = json.RawMessage(`{"43":2}`)
		default:
			mutated.Params[key] = json.RawMessage(`{"x":"z"}`)
		}
		changed, err := BuildKey(mutated)
		if err != nil {
			t.Fatalf("param %s: %v", key, err)
		}
		if changed == baseKey {
			t.Fatalf("param %s change did not change key", key)
		}
	}
	mutations := []struct {
		name   string
		mutate func(*KeyInput)
	}{
		{"tenant", func(in *KeyInput) { in.TenantID = "tenant-b" }},
		{"epoch", func(in *KeyInput) { in.CacheEpoch = "2" }},
		{"model", func(in *KeyInput) { in.RequestedModel = "fast" }},
		{"policy", func(in *KeyInput) { in.PolicyVersion = "policy-v2" }},
		{"system prompt", func(in *KeyInput) { in.Messages[0].Content = json.RawMessage(`"be strict"`) }},
		{"message role", func(in *KeyInput) { in.Messages[1].Role = "assistant" }},
		{"message extra", func(in *KeyInput) { in.Messages[1].Extra["name"] = json.RawMessage(`"v"`) }},
		{"message count", func(in *KeyInput) {
			in.Messages = append(in.Messages, Message{Role: "user", Content: json.RawMessage(`"extra"`)})
		}},
	}
	for _, tc := range mutations {
		input := baseKeyInput()
		tc.mutate(&input)
		changed, err := BuildKey(input)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if changed == baseKey {
			t.Fatalf("%s change did not change key", tc.name)
		}
	}
}

func TestBuildKeyFromRequestIncludesUnknownParams(t *testing.T) {
	req := &interfaces.Request{
		Model: "standard",
		Messages: []interfaces.Message{
			{Role: "user", Content: json.RawMessage(`"hi"`)},
		},
		Params: interfaces.Params{Temperature: floatPtr(0), MaxTokens: intPtr(16)},
		Raw: map[string]json.RawMessage{
			"custom_param": json.RawMessage(`{"a":1}`),
			"top_p":        json.RawMessage(`0.9`),
		},
	}
	base, err := BuildKeyFromRequest("tenant-a", "1", "standard", "policy-v1", req)
	if err != nil {
		t.Fatal(err)
	}
	req2 := *req
	req2.Raw = map[string]json.RawMessage{
		"custom_param": json.RawMessage(`{"a":2}`),
		"top_p":        json.RawMessage(`0.9`),
	}
	changed, err := BuildKeyFromRequest("tenant-a", "1", "standard", "policy-v1", &req2)
	if err != nil {
		t.Fatal(err)
	}
	if base == changed {
		t.Fatal("unknown param change did not change key")
	}
}

func floatPtr(v float64) *float64 { return &v }
func intPtr(v int) *int           { return &v }
