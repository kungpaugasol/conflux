package tokens

import (
	"encoding/json"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func intPtr(v int) *int { return &v }

func TestDefaultEstimatorBounds(t *testing.T) {
	est := NewEstimator(EstimatorConfig{
		BaseTokens:           3,
		PerMessageOverhead:   4,
		DefaultCompletionCap: 512,
		ModelCompletionCaps:  map[string]int{"big": 4096},
	})

	tests := []struct {
		name      string
		model     string
		messages  []interfaces.Message
		maxTokens *int
		want      Estimate
	}{
		{
			name:     "single short message uses default cap",
			model:    "small",
			messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}},
			want:     Estimate{PromptTokens: 3 + 4 + 3, CompletionTokens: 512},
		},
		{
			name:      "max tokens overrides model cap",
			model:     "big",
			messages:  []interfaces.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}},
			maxTokens: intPtr(128),
			want:      Estimate{PromptTokens: 3 + 4 + 3, CompletionTokens: 128},
		},
		{
			name:     "model cap applies when max tokens absent",
			model:    "big",
			messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}},
			want:     Estimate{PromptTokens: 3 + 4 + 3, CompletionTokens: 4096},
		},
		{
			name:  "message overhead and content rounding",
			model: "small",
			messages: []interfaces.Message{
				{Role: "user", Content: json.RawMessage(`"1234567890"`)},
				{Role: "assistant", Content: json.RawMessage(`"1234"`)},
			},
			want: Estimate{
				// chars: 4+12 + 9+6 = 31; ceil(31/3.5)=9; base 3 + 2*4 = 11 => 20
				PromptTokens:     20,
				CompletionTokens: 512,
			},
		},
		{
			name:     "empty messages still bounded",
			model:    "small",
			messages: nil,
			want:     Estimate{PromptTokens: 3, CompletionTokens: 512},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := est.Estimate(tt.model, tt.messages, tt.maxTokens)
			if got != tt.want {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestCeilCharsPerToken(t *testing.T) {
	tests := map[int]int{
		0: 0, 1: 1, 2: 1, 3: 1, 4: 2, 7: 2, 8: 3, 35: 10,
	}
	for chars, want := range tests {
		if got := ceilCharsPerToken(chars); got != want {
			t.Fatalf("chars=%d got=%d want=%d", chars, got, want)
		}
	}
}

func TestExtraContentCounted(t *testing.T) {
	est := NewEstimator(EstimatorConfig{})
	base := est.Estimate("m", []interfaces.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}}, nil)
	withExtra := est.Estimate("m", []interfaces.Message{{
		Role:    "user",
		Content: json.RawMessage(`"hi"`),
		Extra:   map[string]json.RawMessage{"tool_calls": json.RawMessage(`"[long payload]"`)},
	}}, nil)
	if withExtra.PromptTokens <= base.PromptTokens {
		t.Fatalf("expected extra content to increase bound: base=%d extra=%d", base.PromptTokens, withExtra.PromptTokens)
	}
}
