// Package pricing loads an integer micro-dollar price table and computes
// conservative request costs. Floating point is never used for money.
package pricing

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"os"
	"sort"
	"strings"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

const (
	// EnvPricingPath names the environment variable holding the price table path.
	EnvPricingPath = "CONFIG_PRICING_PATH"

	microsPerMillion = 1_000_000
)

var (
	// ErrUnknownModel indicates the model is absent from the price table.
	ErrUnknownModel = errors.New("pricing: unknown model")
	// ErrInvalidUsage indicates negative token counts.
	ErrInvalidUsage = errors.New("pricing: invalid usage")
	// ErrOverflow indicates the cost calculation overflowed int64.
	ErrOverflow = errors.New("pricing: cost overflow")
)

// ModelPrice is the integer micro-dollar list price for one model.
// Prices are micro-dollars per 1,000,000 tokens.
type ModelPrice struct {
	Provider                     string `json:"provider"`
	InputMicrosPerMillionTokens  int64  `json:"input_microdollars_per_million_tokens"`
	OutputMicrosPerMillionTokens int64  `json:"output_microdollars_per_million_tokens"`
}

// Table is an immutable model price table with a version string.
type Table struct {
	version string
	models  map[string]ModelPrice
}

type fileConfig struct {
	Version string               `json:"version"`
	Models  map[string]fileModel `json:"models"`
}

type fileModel struct {
	Provider                     string `json:"provider"`
	InputMicrosPerMillionTokens  *int64 `json:"input_microdollars_per_million_tokens"`
	OutputMicrosPerMillionTokens *int64 `json:"output_microdollars_per_million_tokens"`
}

// Version returns the pricing table version string.
func (t *Table) Version() string {
	if t == nil {
		return ""
	}
	return t.version
}

// Price returns the price entry for model.
func (t *Table) Price(model string) (ModelPrice, bool) {
	if t == nil {
		return ModelPrice{}, false
	}
	p, ok := t.models[model]
	return p, ok
}

// Models returns the sorted model names in the price table.
func (t *Table) Models() []string {
	if t == nil {
		return nil
	}
	models := make([]string, 0, len(t.models))
	for model := range t.models {
		models = append(models, model)
	}
	sort.Strings(models)
	return models
}

// Cost computes the integer micro-dollar cost of a usage record, rounding each
// component up so reservations and charges are never under-estimated.
func (t *Table) Cost(model string, usage interfaces.Usage) (int64, error) {
	return t.CostTokens(model, usage.PromptTokens, usage.CompletionTokens)
}

// CostTokens computes the integer micro-dollar cost for explicit token counts.
func (t *Table) CostTokens(model string, promptTokens, completionTokens int) (int64, error) {
	if t == nil {
		return 0, fmt.Errorf("pricing: nil table")
	}
	if promptTokens < 0 || completionTokens < 0 {
		return 0, ErrInvalidUsage
	}
	price, ok := t.models[model]
	if !ok {
		return 0, fmt.Errorf("%w: %q", ErrUnknownModel, model)
	}
	inputCost, err := mulDivCeil(uint64(promptTokens), uint64(price.InputMicrosPerMillionTokens), microsPerMillion)
	if err != nil {
		return 0, err
	}
	outputCost, err := mulDivCeil(uint64(completionTokens), uint64(price.OutputMicrosPerMillionTokens), microsPerMillion)
	if err != nil {
		return 0, err
	}
	if inputCost > math.MaxInt64 || outputCost > math.MaxInt64 || inputCost > math.MaxInt64-outputCost {
		return 0, ErrOverflow
	}
	return int64(inputCost + outputCost), nil
}

func mulDivCeil(a, b, denominator uint64) (uint64, error) {
	if a == 0 || b == 0 {
		return 0, nil
	}
	hi, lo := bits.Mul64(a, b)
	if hi >= denominator {
		return 0, ErrOverflow
	}
	q, r := bits.Div64(hi, lo, denominator)
	if r != 0 {
		if q == math.MaxUint64 {
			return 0, ErrOverflow
		}
		q++
	}
	return q, nil
}

// LoadFromEnv loads the price table from CONFIG_PRICING_PATH.
func LoadFromEnv() (*Table, error) {
	path := strings.TrimSpace(os.Getenv(EnvPricingPath))
	if path == "" {
		return nil, fmt.Errorf("pricing: %s is not set", EnvPricingPath)
	}
	return LoadFile(path)
}

// LoadFile loads and validates a JSON price table from path.
func LoadFile(path string) (*Table, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("pricing: read price table: %w", err)
	}
	return Parse(data)
}

// Parse decodes and validates the JSON price table document.
func Parse(data []byte) (*Table, error) {
	var decoded fileConfig
	if err := json.Unmarshal(data, &decoded); err != nil {
		return nil, fmt.Errorf("pricing: parse price table: %w", err)
	}
	version := strings.TrimSpace(decoded.Version)
	if version == "" {
		return nil, fmt.Errorf("pricing: version must not be empty")
	}
	if len(decoded.Models) == 0 {
		return nil, fmt.Errorf("pricing: at least one model price is required")
	}
	models := make(map[string]ModelPrice, len(decoded.Models))
	for model, raw := range decoded.Models {
		name := strings.TrimSpace(model)
		if name == "" {
			return nil, fmt.Errorf("pricing: model name must not be empty")
		}
		provider := strings.TrimSpace(raw.Provider)
		if provider == "" {
			return nil, fmt.Errorf("pricing: model %q provider must not be empty", name)
		}
		if raw.InputMicrosPerMillionTokens == nil || raw.OutputMicrosPerMillionTokens == nil {
			return nil, fmt.Errorf("pricing: model %q input and output prices are required", name)
		}
		if *raw.InputMicrosPerMillionTokens < 0 || *raw.OutputMicrosPerMillionTokens < 0 {
			return nil, fmt.Errorf("pricing: model %q prices must be non-negative", name)
		}
		if _, exists := models[name]; exists {
			return nil, fmt.Errorf("pricing: duplicate model %q", name)
		}
		models[name] = ModelPrice{
			Provider:                     provider,
			InputMicrosPerMillionTokens:  *raw.InputMicrosPerMillionTokens,
			OutputMicrosPerMillionTokens: *raw.OutputMicrosPerMillionTokens,
		}
	}
	return &Table{version: version, models: models}, nil
}
