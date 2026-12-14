package pricing

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func priceJSON() string {
	return `{
		"version": "pricing-v1",
		"models": {
			"mock-gpt-4o": {
				"provider": "mock",
				"input_microdollars_per_million_tokens": 2500000,
				"output_microdollars_per_million_tokens": 10000000
			},
			"tiny": {
				"provider": "mock",
				"input_microdollars_per_million_tokens": 1,
				"output_microdollars_per_million_tokens": 1
			},
			"free": {
				"provider": "mock",
				"input_microdollars_per_million_tokens": 0,
				"output_microdollars_per_million_tokens": 0
			}
		}
	}`
}

func TestCostExactMicroDollars(t *testing.T) {
	table, err := Parse([]byte(priceJSON()))
	if err != nil {
		t.Fatal(err)
	}
	if table.Version() != "pricing-v1" {
		t.Fatalf("version = %q", table.Version())
	}
	price, ok := table.Price("mock-gpt-4o")
	if !ok || price.Provider != "mock" {
		t.Fatalf("unexpected price: %+v ok=%v", price, ok)
	}
	tests := []struct {
		name       string
		model      string
		prompt     int
		completion int
		want       int64
	}{
		{name: "exact", model: "mock-gpt-4o", prompt: 1000, completion: 500, want: 2500 + 5000},
		{name: "zero tokens", model: "mock-gpt-4o", prompt: 0, completion: 0, want: 0},
		{name: "rounds up conservatively", model: "tiny", prompt: 1, completion: 1, want: 2},
		{name: "free model", model: "free", prompt: 1000, completion: 1000, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := table.Cost(tt.model, interfaces.Usage{PromptTokens: tt.prompt, CompletionTokens: tt.completion})
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("got %d micros, want %d", got, tt.want)
			}
		})
	}
}

func TestCostErrors(t *testing.T) {
	table, err := Parse([]byte(priceJSON()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.CostTokens("missing", 1, 1); !errors.Is(err, ErrUnknownModel) {
		t.Fatalf("expected unknown model, got %v", err)
	}
	if _, err := table.CostTokens("mock-gpt-4o", -1, 1); !errors.Is(err, ErrInvalidUsage) {
		t.Fatalf("expected invalid usage, got %v", err)
	}
	if _, err := table.CostTokens("mock-gpt-4o", int(^uint(0)>>1), int(^uint(0)>>1)); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected overflow, got %v", err)
	}
}

func TestParseValidationAndFloatsRejected(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "missing version", body: `{"models":{"m":{"provider":"p","input_microdollars_per_million_tokens":1,"output_microdollars_per_million_tokens":1}}}`},
		{name: "empty models", body: `{"version":"v1","models":{}}`},
		{name: "missing provider", body: `{"version":"v1","models":{"m":{"input_microdollars_per_million_tokens":1,"output_microdollars_per_million_tokens":1}}}`},
		{name: "negative price", body: `{"version":"v1","models":{"m":{"provider":"p","input_microdollars_per_million_tokens":-1,"output_microdollars_per_million_tokens":1}}}`},
		{name: "missing price", body: `{"version":"v1","models":{"m":{"provider":"p","input_microdollars_per_million_tokens":1}}}`},
		{name: "fractional price rejected", body: `{"version":"v1","models":{"m":{"provider":"p","input_microdollars_per_million_tokens":1.5,"output_microdollars_per_million_tokens":1}}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Parse([]byte(tt.body)); err == nil {
				t.Fatal("expected parse error")
			}
		})
	}
}

func TestLoadFileAndEnv(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pricing.json")
	if err := os.WriteFile(path, []byte(priceJSON()), 0o600); err != nil {
		t.Fatal(err)
	}
	table, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if table.Version() != "pricing-v1" {
		t.Fatalf("version = %q", table.Version())
	}
	t.Setenv(EnvPricingPath, path)
	if _, err := LoadFromEnv(); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvPricingPath, "")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected error when env path missing")
	}
}
