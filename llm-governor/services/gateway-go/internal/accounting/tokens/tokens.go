// Package tokens provides conservative token-count upper bounds.
//
// Estimates returned by this package are deliberately upper bounds used for
// pre-execution budget reservation. They are not exact tokenizer truth and
// must be replaced by an exact estimator when precision is required.
package tokens

import "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"

const (
	defaultBaseTokens         = 3
	defaultPerMessageOverhead = 4
	defaultCompletionCap      = 1024
	// charsPerToken is 3.5 represented as the exact integer ratio 7/2.
	charsNumerator   = 7
	charsDenominator = 2
)

// Estimate is a conservative token upper bound split by prompt and completion.
type Estimate struct {
	PromptTokens     int
	CompletionTokens int
}

// TotalTokens returns the sum of prompt and completion token bounds.
func (e Estimate) TotalTokens() int {
	return e.PromptTokens + e.CompletionTokens
}

// Estimator produces token upper bounds for a request.
type Estimator interface {
	Estimate(model string, messages []interfaces.Message, maxTokens *int) Estimate
}

// EstimatorConfig configures a DefaultEstimator.
type EstimatorConfig struct {
	BaseTokens           int
	PerMessageOverhead   int
	DefaultCompletionCap int
	ModelCompletionCaps  map[string]int
}

// DefaultEstimator implements conservative upper-bound estimation using
// chars/3.5 plus per-message overhead and per-model completion caps.
type DefaultEstimator struct {
	baseTokens           int
	perMessageOverhead   int
	defaultCompletionCap int
	modelCaps            map[string]int
}

// NewEstimator builds a DefaultEstimator. Zero values fall back to conservative
// defaults.
func NewEstimator(cfg EstimatorConfig) *DefaultEstimator {
	base := cfg.BaseTokens
	if base <= 0 {
		base = defaultBaseTokens
	}
	overhead := cfg.PerMessageOverhead
	if overhead <= 0 {
		overhead = defaultPerMessageOverhead
	}
	defaultCap := cfg.DefaultCompletionCap
	if defaultCap <= 0 {
		defaultCap = defaultCompletionCap
	}
	caps := make(map[string]int, len(cfg.ModelCompletionCaps))
	for model, capTokens := range cfg.ModelCompletionCaps {
		if capTokens > 0 {
			caps[model] = capTokens
		}
	}
	return &DefaultEstimator{
		baseTokens:           base,
		perMessageOverhead:   overhead,
		defaultCompletionCap: defaultCap,
		modelCaps:            caps,
	}
}

// Estimate returns conservative prompt and completion token upper bounds. It
// counts serialized message bytes for prompt content and retains no prompt
// text.
func (e *DefaultEstimator) Estimate(model string, messages []interfaces.Message, maxTokens *int) Estimate {
	if e == nil {
		e = NewEstimator(EstimatorConfig{})
	}
	chars := 0
	for _, message := range messages {
		chars += len(message.Role)
		chars += len(message.Content)
		for key, value := range message.Extra {
			chars += len(key) + len(value) + 4
		}
	}
	promptTokens := e.baseTokens + len(messages)*e.perMessageOverhead + ceilCharsPerToken(chars)

	completionTokens := e.defaultCompletionCap
	if modelCap, ok := e.modelCaps[model]; ok && modelCap > 0 {
		completionTokens = modelCap
	}
	if maxTokens != nil && *maxTokens > 0 {
		completionTokens = *maxTokens
	}
	return Estimate{
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
	}
}

func ceilCharsPerToken(chars int) int {
	if chars <= 0 {
		return 0
	}
	numerator := chars * charsDenominator
	return (numerator + charsNumerator - 1) / charsNumerator
}
