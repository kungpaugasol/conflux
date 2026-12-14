package metrics

import (
	"context"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
)

// EngineObserver adapts Telemetry to the engine.Observer interface.
type EngineObserver struct {
	Telemetry *Telemetry
}

// IncInflight increments the inflight gauge.
func (o *EngineObserver) IncInflight() {
	if o != nil && o.Telemetry != nil {
		o.Telemetry.InflightAdd(1)
	}
}

// DecInflight decrements the inflight gauge.
func (o *EngineObserver) DecInflight() {
	if o != nil && o.Telemetry != nil {
		o.Telemetry.InflightAdd(-1)
	}
}

// RecordOutcome records streaming time to first token.
func (o *EngineObserver) RecordOutcome(outcome engine.Outcome) {
	if o == nil || o.Telemetry == nil {
		return
	}
	if outcome.Stream && outcome.TimeToFirst > 0 {
		o.Telemetry.ObserveTTFT(context.Background(), outcome.Provider, outcome.Model, outcome.TimeToFirst.Seconds())
	}
}
