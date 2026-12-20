package optimization

import (
	"regexp"
	"strings"
	"unicode"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
)

var (
	agentPattern = regexp.MustCompile(`(?i)(?:agent_id|agent)\s*[=:]\s*([A-Za-z0-9._:-]{1,128})`)
	taskPattern  = regexp.MustCompile(`(?i)(?:task_type|task_id|task)\s*[=:]\s*([A-Za-z0-9._:-]{1,128})`)
	modelPattern = regexp.MustCompile(`(?i)(?:target_model|cheaper_model|route_to|select_model|model)\s*[=:]\s*([A-Za-z0-9._:@/-]{1,128})`)
	agentToken   = regexp.MustCompile(`(?i)\b(agent[-_][A-Za-z0-9._-]{1,64})`)
	taskToken    = regexp.MustCompile(`(?i)\b(task[-_][A-Za-z0-9._-]{1,64})`)
)

func normalizeTypeAlias(raw string) string {
	value := strings.ToLower(strings.TrimSpace(raw))
	value = strings.ReplaceAll(value, "-", "_")
	value = strings.ReplaceAll(value, " ", "_")
	switch value {
	case "duplicate_suppression", "deduplicate", "deduplication", "suppress_duplicates", "duplicate_suppression_overlay":
		return TypeDuplicateSuppression
	case "model_routing", "routing", "model_route", "model_routing_overlay":
		return TypeModelRouting
	case "consolidation", "agent_consolidation", "consolidate_agents":
		return TypeConsolidation
	case "parallelization", "parallelisation", "parallelize":
		return TypeParallelization
	case "handoff_reduction", "reduced_handoffs", "reduce_handoffs", "handoff_consolidation":
		return TypeHandoffReduction
	case "advisory", "advisory_only", "":
		return TypeAdvisory
	default:
		return value
	}
}

func normalizeTypeList(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, item := range in {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if item == "*" {
			return nil
		}
		norm := normalizeTypeAlias(item)
		if !seen[norm] {
			seen[norm] = true
			out = append(out, norm)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func NormalizeType(explicit, proposed, original string) string {
	if strings.TrimSpace(explicit) != "" {
		norm := normalizeTypeAlias(explicit)
		if norm != "" {
			return norm
		}
	}
	text := strings.ToLower(strings.TrimSpace(proposed + " " + original))
	if strings.HasPrefix(text, "experiment") || strings.Contains(text, "experiment:") || strings.Contains(text, "experiment_") {
		return TypeAdvisory
	}
	if (strings.Contains(text, "dedup") || strings.Contains(text, "duplicate") || strings.Contains(text, "reuse_canonical") || strings.Contains(text, "suppress")) &&
		!strings.Contains(text, "context") {
		return TypeDuplicateSuppression
	}
	if strings.Contains(text, "parallel") {
		return TypeParallelization
	}
	if strings.Contains(text, "handoff") {
		return TypeHandoffReduction
	}
	if strings.Contains(text, "consolidat") || strings.Contains(text, "merge_agent") {
		return TypeConsolidation
	}
	if strings.Contains(text, "model_routing") || strings.Contains(text, "route_agent") ||
		strings.Contains(text, "reroute") || strings.Contains(text, "cheaper_model") ||
		strings.Contains(text, "change_model") || strings.Contains(text, "select_model") {
		return TypeModelRouting
	}
	return TypeAdvisory
}

func ExecutionModeForType(typ string) string {
	switch normalizeTypeAlias(typ) {
	case TypeDuplicateSuppression, TypeModelRouting:
		return workflow.ModeGatewayEnforced
	case TypeConsolidation, TypeParallelization, TypeHandoffReduction:
		return workflow.ModeOrchestratorDirective
	default:
		return workflow.ModeAdvisory
	}
}

func AffectedExecutionCount(rec workflow.Recommendation) int {
	if rec.AffectedExecutions > 0 {
		return int(rec.AffectedExecutions)
	}
	seen := make(map[string]bool)
	for _, item := range rec.Evidence {
		value := strings.TrimSpace(item)
		lower := strings.ToLower(value)
		if strings.HasPrefix(lower, "execution:") {
			id := strings.TrimSpace(value[len("execution:"):])
			if id != "" {
				seen[id] = true
			}
		}
	}
	return len(seen)
}

func extractScopedTargets(rec workflow.Recommendation) (agent, task, model string) {
	agent = safeTargetValue(rec.TargetAgentID)
	task = safeTargetValue(rec.TargetTaskType)
	model = safeModelValue(rec.TargetModel)
	if agent != "" && task != "" && model != "" {
		return
	}
	sources := []string{
		rec.Directive,
		rec.ProposedStrategy,
		rec.OriginalStrategy,
		rec.Explanation,
		strings.Join(rec.Evidence, " "),
	}
	for _, source := range sources {
		if source == "" {
			continue
		}
		if agent == "" {
			if m := agentPattern.FindStringSubmatch(source); len(m) == 2 {
				agent = safeTargetValue(m[1])
			}
		}
		if task == "" {
			if m := taskPattern.FindStringSubmatch(source); len(m) == 2 {
				task = safeTargetValue(m[1])
			}
		}
		if model == "" {
			if m := modelPattern.FindStringSubmatch(source); len(m) == 2 {
				model = safeModelValue(m[1])
			}
		}
		if agent != "" && task != "" && model != "" {
			break
		}
	}
	if (agent == "" || task == "") && strings.Contains(strings.ToLower(rec.ProposedStrategy), "model") {
		text := rec.ProposedStrategy
		if agent == "" {
			if m := agentToken.FindStringSubmatch(text); len(m) == 2 {
				agent = safeTargetValue(m[1])
			}
		}
		if task == "" {
			if m := taskToken.FindStringSubmatch(text); len(m) == 2 {
				task = safeTargetValue(m[1])
			}
		}
	}
	return agent, task, model
}

func safeTargetValue(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > 128 {
		return ""
	}
	for _, r := range raw {
		if r > 127 || unicode.IsControl(r) {
			return ""
		}
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-', r == '_', r == '.', r == ':':
		default:
			return ""
		}
	}
	return raw
}

func safeModelValue(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > 128 {
		return ""
	}
	for _, r := range raw {
		if r > 127 || unicode.IsControl(r) {
			return ""
		}
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-', r == '_', r == '.', r == ':', r == '@', r == '/':
		default:
			return ""
		}
	}
	return raw
}

func truncateString(raw string, max int) string {
	raw = strings.TrimSpace(raw)
	if len(raw) <= max {
		return raw
	}
	if max <= 0 {
		return ""
	}
	return strings.TrimSpace(raw[:max])
}

func NormalizeRecommendation(rec workflow.Recommendation, result workflow.EvaluationResult, graph workflow.Graph) workflow.Recommendation {
	if rec.RecommendationID == "" {
		rec.RecommendationID = "rec-generated"
	}
	if rec.AnalyzerVersion == "" {
		rec.AnalyzerVersion = result.AnalyzerVersion
	}
	if rec.RuleSetVersion == "" {
		rec.RuleSetVersion = result.RuleSetVersion
	}
	if rec.InputGraphHash == "" {
		if result.InputGraphHash != "" {
			rec.InputGraphHash = result.InputGraphHash
		} else {
			rec.InputGraphHash = graph.InputGraphHash
		}
	}
	rec.Type = NormalizeType(rec.Type, rec.ProposedStrategy, rec.OriginalStrategy)
	rec.ExecutionMode = ExecutionModeForType(rec.Type)
	agent, task, model := extractScopedTargets(rec)
	if rec.TargetAgentID == "" {
		rec.TargetAgentID = agent
	}
	if rec.TargetTaskType == "" {
		rec.TargetTaskType = task
	}
	if rec.TargetModel == "" {
		rec.TargetModel = model
	}
	if rec.AffectedExecutions <= 0 {
		rec.AffectedExecutions = int64(AffectedExecutionCount(rec))
	}
	if rec.Directive == "" {
		rec.Directive = truncateString(rec.ProposedStrategy, 256)
	} else {
		rec.Directive = truncateString(rec.Directive, 512)
	}
	return rec
}

func NormalizeEvaluation(result *workflow.EvaluationResult, graph workflow.Graph) {
	if result == nil {
		return
	}
	if result.InputGraphHash == "" {
		result.InputGraphHash = graph.InputGraphHash
	}
	for i := range result.Recommendations {
		result.Recommendations[i] = NormalizeRecommendation(result.Recommendations[i], *result, graph)
	}
}
