package integrity

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

// ReplayStore is the read surface needed for decision replay.
type ReplayStore interface {
	LoadRoutingEvents(ctx context.Context, tenant string, since *time.Time) ([]events.Event, error)
	LoadConfigSnapshot(ctx context.Context, sha256Hex string) (body string, kind string, found bool, err error)
}

// ReplayOptions controls decision replay.
type ReplayOptions struct {
	Tenant string
	Since  *time.Time
}

// ReplayReport summarizes decision replay results.
type ReplayReport struct {
	Matched       int    `json:"matched"`
	Mismatched    int    `json:"mismatched"`
	Unreplayable  int    `json:"unreplayable"`
	FirstMismatch string `json:"first_mismatch,omitempty"`
	FirstUnreplay string `json:"first_unreplayable,omitempty"`
}

type recordedAdvisor struct {
	rec events.AdvisorRecommendation
}

func (a recordedAdvisor) RecommendRoute(_ context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
	idx := -1
	for i, candidate := range req.GetCandidates() {
		if candidate.GetProvider() == a.rec.Provider && candidate.GetModel() == a.rec.Model {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil, fmt.Errorf("recorded advisor target %s/%s not in candidate set", a.rec.Provider, a.rec.Model)
	}
	name, version := splitModelVersion(a.rec.AdvisorModelVersion)
	return &intelligencev1.RouteResponse{
		Recommendations: []*intelligencev1.Recommendation{{
			CandidateIndex: uint32(idx),
			Score:          a.rec.Confidence,
			Confidence:     a.rec.Confidence,
		}},
		ModelVersion:         &commonv1.ModelVersion{Name: name, Version: version},
		FeatureSchemaVersion: req.GetFeatures().GetFeatureSchemaVersion(),
		PolicyVersion:        req.GetPolicyVersion(),
	}, nil
}

func splitModelVersion(raw string) (string, string) {
	raw = strings.TrimSpace(raw)
	if name, version, ok := strings.Cut(raw, "/"); ok && name != "" && version != "" {
		return name, version
	}
	if raw == "" {
		raw = "recorded-advisor"
	}
	return raw, "replayed"
}

// ReplayDecisions rebuilds the router from content-addressed snapshots and
// compares recorded decisions without re-executing the advisor.
func ReplayDecisions(ctx context.Context, store ReplayStore, opts ReplayOptions) (ReplayReport, error) {
	if store == nil {
		return ReplayReport{}, fmt.Errorf("integrity: nil replay store")
	}
	evs, err := store.LoadRoutingEvents(ctx, opts.Tenant, opts.Since)
	if err != nil {
		return ReplayReport{}, err
	}
	var report ReplayReport
	loc := func(ev events.Event) string {
		return fmt.Sprintf("event_id=%s request_id=%s tenant=%s ts=%s",
			ev.EventID, ev.RequestID, ev.TenantID, ev.Timestamp.UTC().Format(time.RFC3339Nano))
	}
	markMismatch := func(ev events.Event, reason string) {
		report.Mismatched++
		if report.FirstMismatch == "" {
			report.FirstMismatch = fmt.Sprintf("%s reason=%s", loc(ev), reason)
		}
	}
	markUnreplayable := func(ev events.Event, reason string) {
		report.Unreplayable++
		if report.FirstUnreplay == "" {
			report.FirstUnreplay = fmt.Sprintf("%s reason=%s", loc(ev), reason)
		}
	}
	for _, ev := range evs {
		ri := ev.RoutingInputs
		if err := events.ValidateEvent(ev); err != nil {
			markUnreplayable(ev, "missing_or_invalid_version: "+err.Error())
			continue
		}
		if ri == nil {
			markUnreplayable(ev, "missing_routing_inputs")
			continue
		}
		policyBody, policyKind, found, err := store.LoadConfigSnapshot(ctx, ri.PolicyConfigSHA256)
		if err != nil {
			return report, err
		}
		if !found {
			markUnreplayable(ev, "missing_snapshot:policy")
			continue
		}
		if policyKind != "" && policyKind != "policy" {
			markUnreplayable(ev, "wrong_snapshot_kind:policy")
			continue
		}
		if err := verifySnapshotHash(ri.PolicyConfigSHA256, policyBody); err != nil {
			markMismatch(ev, "snapshot_hash_mismatch:policy")
			continue
		}
		pricingBody, pricingKind, found, err := store.LoadConfigSnapshot(ctx, ri.PricingConfigSHA256)
		if err != nil {
			return report, err
		}
		if !found {
			markUnreplayable(ev, "missing_snapshot:pricing")
			continue
		}
		if pricingKind != "" && pricingKind != "pricing" {
			markUnreplayable(ev, "wrong_snapshot_kind:pricing")
			continue
		}
		if err := verifySnapshotHash(ri.PricingConfigSHA256, pricingBody); err != nil {
			markMismatch(ev, "snapshot_hash_mismatch:pricing")
			continue
		}
		policy, err := routing.ParsePolicy([]byte(policyBody))
		if err != nil {
			markUnreplayable(ev, "invalid_snapshot:policy")
			continue
		}
		priceTable, err := pricing.Parse([]byte(pricingBody))
		if err != nil {
			markUnreplayable(ev, "invalid_snapshot:pricing")
			continue
		}
		router, err := routing.NewRouter(policy)
		if err != nil {
			markUnreplayable(ev, "router_build_failed")
			continue
		}
		if policy.Strategy() == routing.StrategyMLAssisted && ri.AdvisorRecommendation.AdvisorUsed {
			router.SetAdvisor(recordedAdvisor{rec: ri.AdvisorRecommendation})
		}
		candidates := make(routing.Candidates, 0, len(ri.Candidates))
		for _, c := range ri.Candidates {
			price, _ := priceTable.Price(c.Model)
			candidates = append(candidates, routing.Candidate{
				Provider:                     c.Provider,
				Model:                        c.Model,
				ContextWindow:                policy.ContextWindow(c.Model),
				InputMicrosPerMillionTokens:  price.InputMicrosPerMillionTokens,
				OutputMicrosPerMillionTokens: price.OutputMicrosPerMillionTokens,
				Open:                         c.BreakerState == "open",
				MLEligible:                   policy.MLEligible(c.Provider, c.Model),
			})
		}
		meta := metadata.RequestMeta{
			TenantID:                  ev.TenantID,
			Model:                     ri.RequestedModel,
			EstimatedPromptTokens:     int(ri.Features.PromptTokensLowerBound),
			EstimatedCompletionTokens: int(ri.Features.CompletionTokensLowerBound),
			MessageCount:              int(ri.Features.MessageCount),
			Tags:                      append([]string(nil), ri.Features.TenantTags...),
			WorkflowID:                ev.WorkflowID,
			TaskID:                    ev.TaskID,
			AgentID:                   ev.AgentID,
			ExecutionID:               ev.ExecutionID,
			HasWorkflowHeaders:        ev.WorkflowID != "",
		}
		if meta.Model == "" {
			meta.Model = ev.RequestedModel
		}
		decision, err := router.Route(ctx, meta, candidates)
		if err != nil {
			markMismatch(ev, "route_error: "+err.Error())
			continue
		}
		fallbackChain := make([]string, 0, len(decision.Fallbacks))
		for _, fb := range decision.Fallbacks {
			fallbackChain = append(fallbackChain, fb.Model)
		}
		if decision.Provider != ev.SelectedProvider {
			markMismatch(ev, fmt.Sprintf("provider recorded=%q replayed=%q", ev.SelectedProvider, decision.Provider))
			continue
		}
		if decision.Model != ev.SelectedModel {
			markMismatch(ev, fmt.Sprintf("model recorded=%q replayed=%q", ev.SelectedModel, decision.Model))
			continue
		}
		if decision.Reason != ev.RoutingDecision.Reason {
			markMismatch(ev, fmt.Sprintf("reason recorded=%q replayed=%q", ev.RoutingDecision.Reason, decision.Reason))
			continue
		}
		if !equalStrings(ev.RoutingDecision.FallbackChain, fallbackChain) {
			markMismatch(ev, fmt.Sprintf("fallback_chain recorded=%v replayed=%v", ev.RoutingDecision.FallbackChain, fallbackChain))
			continue
		}
		report.Matched++
	}
	return report, nil
}

func verifySnapshotHash(expected, body string) error {
	sum := sha256.Sum256([]byte(body))
	if !strings.EqualFold(hex.EncodeToString(sum[:]), strings.TrimSpace(expected)) {
		return fmt.Errorf("snapshot hash mismatch")
	}
	return nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
