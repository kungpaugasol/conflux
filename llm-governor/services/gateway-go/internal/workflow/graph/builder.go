package graph

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

// ErrCycleDetected is returned when the declared dependency/retry graph has a cycle.
var ErrCycleDetected = errors.New("workflow graph: cycle detected")

// CycleError is a typed cycle-detection error.
type CycleError struct {
	WorkflowID string
	Cycle      []string
}

func (e *CycleError) Error() string {
	if e == nil {
		return ErrCycleDetected.Error()
	}
	if len(e.Cycle) > 0 {
		return fmt.Sprintf("workflow graph: cycle detected in %q: %v", e.WorkflowID, e.Cycle)
	}
	return fmt.Sprintf("workflow graph: cycle detected in %q", e.WorkflowID)
}

// Unwrap allows errors.Is(err, ErrCycleDetected).
func (e *CycleError) Unwrap() error { return ErrCycleDetected }

// Input is the complete execution/event set from which a graph is built.
type Input struct {
	Workflow   Workflow
	Executions []Execution
	Edges      []Edge
	Events     []Event
}

// Build constructs a deterministic graph purely from the input set. The same
// set in any order produces identical executions, edges, nodes, findings, and
// graph hash. Cycles return a typed *CycleError and mark the graph invalid.
func Build(in Input) (Graph, error) {
	workflow := in.Workflow
	execs := canonicalExecutions(in.Executions)
	if len(execs) == 0 && len(in.Events) > 0 {
		execs = executionsFromEvents(in.Events, workflow)
	}
	edgeMap := make(map[string]Edge)
	addEdge := func(edge Edge) {
		edge = normalizeEdge(edge)
		if edge.From == "" || edge.To == "" {
			return
		}
		key := edgeKey(edge)
		existing, ok := edgeMap[key]
		if !ok || edge.TransferredTokens > existing.TransferredTokens {
			edgeMap[key] = edge
		}
	}
	for _, edge := range in.Edges {
		addEdge(edge)
	}
	events := canonicalEvents(in.Events, workflow.CreatedAt)
	for _, ev := range events {
		collectEventEdges(ev, addEdge)
	}
	for _, exec := range execs {
		if exec.ParentExecutionID != "" {
			addEdge(Edge{
				From: exec.ParentExecutionID, To: exec.ExecutionID,
				Type: EdgeDelegation, Origin: OriginDeclared,
			})
		}
		if exec.RetryOf != "" {
			addEdge(Edge{
				From: exec.RetryOf, To: exec.ExecutionID,
				Type: EdgeRetryOf, Origin: OriginDeclared,
			})
		}
		for _, dep := range exec.DependsOn {
			if dep == "" {
				continue
			}
			addEdge(Edge{
				From: dep, To: exec.ExecutionID,
				Type: EdgeDependency, Origin: OriginDeclared,
			})
		}
	}
	// Inferred temporal sequence edges are stored separately from declared
	// relationships and are never used as proof of dependency or independence.
	for i := 1; i < len(execs); i++ {
		addEdge(Edge{
			From:     execs[i-1].ExecutionID,
			To:       execs[i].ExecutionID,
			Type:     EdgeTemporal,
			Origin:   OriginInferred,
			Inferred: true,
		})
	}
	edges := make([]Edge, 0, len(edgeMap))
	for _, edge := range edgeMap {
		edges = append(edges, edge)
	}
	sort.Slice(edges, func(i, j int) bool { return edgeKey(edges[i]) < edgeKey(edges[j]) })

	g := Graph{
		Workflow:   workflow,
		Executions: execs,
		Edges:      edges,
	}
	cycle, err := detectCycle(g)
	if err != nil {
		g.GraphInvalid = true
		g.GraphError = err.Error()
		g.Workflow.GraphInvalid = true
		g.Workflow.GraphError = err.Error()
		g.Findings = deriveFindings(g)
		g.Nodes = buildNodes(g, nil)
		g.InputGraphHash = Hash(g)
		return g, &CycleError{WorkflowID: workflow.WorkflowID, Cycle: cycle}
	}
	g.CriticalPath, g.CriticalPathLatencyMS = CriticalPath(g)
	critical := make(map[string]bool, len(g.CriticalPath))
	for _, id := range g.CriticalPath {
		critical[id] = true
	}
	g.Nodes = buildNodes(g, critical)
	g.Findings = deriveFindings(g)
	g.InputGraphHash = Hash(g)
	return g, nil
}

// Hash returns the canonical SHA-256 hash of the graph's canonical set.
func Hash(g Graph) string {
	type canonical struct {
		Workflow   Workflow    `json:"workflow"`
		Executions []Execution `json:"executions"`
		Edges      []Edge      `json:"edges"`
	}
	execs := canonicalExecutions(g.Executions)
	edges := append([]Edge(nil), g.Edges...)
	sort.Slice(edges, func(i, j int) bool { return edgeKey(edges[i]) < edgeKey(edges[j]) })
	payload, _ := json.Marshal(canonical{Workflow: g.Workflow, Executions: execs, Edges: edges})
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func canonicalExecutions(in []Execution) []Execution {
	out := make([]Execution, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, exec := range in {
		if exec.ExecutionID == "" || seen[exec.ExecutionID] {
			continue
		}
		seen[exec.ExecutionID] = true
		clone := exec
		if len(exec.DependsOn) > 0 {
			deps := append([]string(nil), exec.DependsOn...)
			sort.Strings(deps)
			unique := deps[:0]
			for _, dep := range deps {
				if dep == "" || (len(unique) > 0 && unique[len(unique)-1] == dep) {
					continue
				}
				unique = append(unique, dep)
			}
			clone.DependsOn = unique
		}
		if len(exec.MessageHashes) > 0 {
			clone.MessageHashes = append([]MessageHash(nil), exec.MessageHashes...)
		}
		out = append(out, clone)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].StartedAt.Equal(out[j].StartedAt) {
			if out[i].StartedAt.IsZero() {
				return false
			}
			if out[j].StartedAt.IsZero() {
				return true
			}
			return out[i].StartedAt.Before(out[j].StartedAt)
		}
		return out[i].ExecutionID < out[j].ExecutionID
	})
	return out
}

func canonicalEvents(in []Event, fallback time.Time) []Event {
	out := append([]Event(nil), in...)
	sort.Slice(out, func(i, j int) bool {
		ti := effectiveEventTime(out[i], fallback)
		tj := effectiveEventTime(out[j], fallback)
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		if out[i].EventType != out[j].EventType {
			return out[i].EventType < out[j].EventType
		}
		return out[i].EventID < out[j].EventID
	})
	return out
}

func effectiveEventTime(ev Event, fallback time.Time) time.Time {
	if !ev.Timestamp.IsZero() {
		return ev.Timestamp.UTC()
	}
	if !ev.StartedAt.IsZero() {
		return ev.StartedAt.UTC()
	}
	if !ev.EndedAt.IsZero() {
		return ev.EndedAt.UTC()
	}
	return fallback.UTC()
}

func executionsFromEvents(events []Event, workflow Workflow) []Execution {
	canonical := canonicalEvents(events, workflow.CreatedAt)
	byID := make(map[string]Execution)
	for _, ev := range canonical {
		id := ev.ExecutionID
		if id == "" {
			continue
		}
		exec, ok := byID[id]
		if !ok {
			exec = Execution{
				ExecutionID: id,
				WorkflowID:  workflow.WorkflowID,
				Status:      ExecutionPending,
				StartedAt:   effectiveEventTime(ev, workflow.CreatedAt),
			}
		}
		if ev.AgentID != "" {
			exec.AgentID = ev.AgentID
		}
		if ev.TaskID != "" {
			exec.TaskID = ev.TaskID
		}
		if ev.ParentExecutionID != "" {
			exec.ParentExecutionID = ev.ParentExecutionID
		}
		if ev.RetryOf != "" {
			exec.RetryOf = ev.RetryOf
		}
		if len(ev.DependsOn) > 0 {
			exec.DependsOn = uniqueSortedStrings(append(exec.DependsOn, ev.DependsOn...))
		}
		if ev.Model != "" {
			exec.Model = ev.Model
		}
		if ev.Provider != "" {
			exec.Provider = ev.Provider
		}
		if ev.InputTokens > 0 {
			exec.InputTokens = ev.InputTokens
		}
		if ev.OutputTokens > 0 {
			exec.OutputTokens = ev.OutputTokens
		}
		if ev.CostMicroUSD > 0 {
			exec.CostMicroUSD = ev.CostMicroUSD
		}
		if ev.SavedCostMicroUSD > 0 {
			exec.SavedCostMicroUSD = ev.SavedCostMicroUSD
		}
		if ev.CacheHit {
			exec.CacheHit = true
		}
		if ev.LatencyMS > 0 {
			exec.LatencyMS = ev.LatencyMS
		}
		if ev.QueueWaitMS > 0 {
			exec.QueueWaitMS = ev.QueueWaitMS
		}
		if len(ev.MessageHashes) > 0 {
			exec.MessageHashes = append([]MessageHash(nil), ev.MessageHashes...)
		}
		if ev.InputHash != "" {
			exec.InputHash = ev.InputHash
		}
		if ev.OutputHash != "" {
			exec.OutputHash = ev.OutputHash
		}
		started := ev.StartedAt
		if started.IsZero() {
			started = ev.Timestamp
		}
		if !started.IsZero() && (exec.StartedAt.IsZero() || started.Before(exec.StartedAt)) {
			exec.StartedAt = started
		}
		if !ev.EndedAt.IsZero() {
			exec.EndedAt = ev.EndedAt
		}
		if ev.Status != "" {
			exec.Status = ev.Status
		}
		byID[id] = exec
	}
	out := make([]Execution, 0, len(byID))
	for _, exec := range byID {
		out = append(out, exec)
	}
	return out
}

func uniqueSortedStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func collectEventEdges(ev Event, add func(Edge)) {
	switch ev.EventType {
	case EventHandoff, EventDependsOn, EventEdge:
	default:
		return
	}
	if ev.Edge != nil {
		add(*ev.Edge)
	}
	if ev.EventType == EventDependsOn {
		for _, dep := range ev.DependsOn {
			add(Edge{
				From: dep, To: ev.ExecutionID,
				Type: EdgeDependency, Origin: OriginDeclared,
			})
		}
	}
	if ev.EventType == EventHandoff && ev.Edge == nil {
		add(Edge{
			From: ev.ParentExecutionID, To: ev.ExecutionID,
			Type: EdgeHandoff, Origin: OriginDeclared,
		})
	}
}

func normalizeEdge(edge Edge) Edge {
	inferred := edge.Inferred || edge.Origin == OriginInferred
	if inferred {
		edge.Origin = OriginInferred
		edge.Inferred = true
	} else {
		edge.Origin = OriginDeclared
		edge.Inferred = false
	}
	if edge.Type == "" {
		edge.Type = EdgeDependency
	}
	if edge.TransferredTokens < 0 {
		edge.TransferredTokens = 0
	}
	return edge
}

func edgeKey(edge Edge) string {
	inferred := "0"
	if edge.Inferred || edge.Origin == OriginInferred {
		inferred = "1"
	}
	return edge.From + "\x00" + edge.To + "\x00" + string(edge.Type) + "\x00" + string(edge.Origin) + "\x00" + inferred
}

func declaredEdges(g Graph) []Edge {
	out := make([]Edge, 0, len(g.Edges))
	for _, edge := range g.Edges {
		if edge.Inferred || edge.Origin == OriginInferred {
			continue
		}
		out = append(out, edge)
	}
	sort.Slice(out, func(i, j int) bool { return edgeKey(out[i]) < edgeKey(out[j]) })
	return out
}

func inferredEdges(g Graph) []Edge {
	out := make([]Edge, 0)
	for _, edge := range g.Edges {
		if edge.Inferred || edge.Origin == OriginInferred {
			out = append(out, edge)
		}
	}
	sort.Slice(out, func(i, j int) bool { return edgeKey(out[i]) < edgeKey(out[j]) })
	return out
}

func deriveFindings(g Graph) []Finding {
	findings := make([]Finding, 0)
	for _, exec := range g.Executions {
		if exec.Status == ExecutionFailed {
			findings = append(findings, Finding{
				FindingID:         "failed:" + exec.ExecutionID,
				Code:              "execution_failed",
				Severity:          "high",
				SubjectID:         exec.ExecutionID,
				Message:           fmt.Sprintf("execution %s failed", exec.ExecutionID),
				EvidenceCost:      exec.CostMicroUSD,
				EvidenceLatencyMS: exec.LatencyMS,
			})
		}
		if exec.RetryOf != "" || exec.Status == ExecutionRetried {
			findings = append(findings, Finding{
				FindingID:         "retry:" + exec.ExecutionID,
				Code:              "retry_overhead",
				Severity:          "medium",
				SubjectID:         exec.ExecutionID,
				Message:           fmt.Sprintf("execution %s is a retry of %s", exec.ExecutionID, exec.RetryOf),
				EvidenceCost:      exec.CostMicroUSD,
				EvidenceLatencyMS: exec.LatencyMS,
			})
		}
		if exec.Status == ExecutionSkipped || exec.Status == ExecutionConditional {
			findings = append(findings, Finding{
				FindingID:         "skipped:" + exec.ExecutionID,
				Code:              "execution_skipped",
				Severity:          "low",
				SubjectID:         exec.ExecutionID,
				Message:           fmt.Sprintf("execution %s status is %s", exec.ExecutionID, exec.Status),
				EvidenceCost:      exec.CostMicroUSD,
				EvidenceLatencyMS: exec.LatencyMS,
			})
		}
	}
	taskCounts := make(map[string]int)
	for _, exec := range g.Executions {
		if exec.TaskID != "" {
			taskCounts[exec.AgentID+"\x00"+exec.TaskID]++
		}
	}
	taskKeys := make([]string, 0, len(taskCounts))
	for key := range taskCounts {
		taskKeys = append(taskKeys, key)
	}
	sort.Strings(taskKeys)
	for _, key := range taskKeys {
		if taskCounts[key] < 2 {
			continue
		}
		findings = append(findings, Finding{
			FindingID: "dup:" + key,
			Code:      "duplicate_task_execution",
			Severity:  "medium",
			SubjectID: key,
			Message:   fmt.Sprintf("task executed %d times by the same agent", taskCounts[key]),
		})
	}
	for _, edge := range g.Edges {
		if edge.Type == EdgeHandoff && edge.TransferredTokens > 0 {
			findings = append(findings, Finding{
				FindingID: "handoff:" + edge.From + "->" + edge.To,
				Code:      "handoff_transfer",
				Severity:  "low",
				SubjectID: edge.From + "->" + edge.To,
				Message:   fmt.Sprintf("handoff transferred %d tokens", edge.TransferredTokens),
			})
		}
	}
	sort.Slice(findings, func(i, j int) bool { return findings[i].FindingID < findings[j].FindingID })
	return findings
}

func buildNodes(g Graph, critical map[string]bool) []Node {
	execByID := make(map[string]Execution, len(g.Executions))
	for _, exec := range g.Executions {
		execByID[exec.ExecutionID] = exec
	}
	fanIn, fanOut := fanCounts(g)
	nodes := make([]Node, 0, len(g.Executions))
	for _, exec := range g.Executions {
		isRetry := exec.RetryOf != "" || exec.Status == ExecutionRetried
		retryCost := int64(0)
		if isRetry {
			retryCost = exec.CostMicroUSD
		}
		totalTokens := exec.InputTokens + exec.OutputTokens
		metrics := NodeMetrics{
			CostMicroUSD:      exec.CostMicroUSD,
			SavedCostMicroUSD: exec.SavedCostMicroUSD,
			RetryCostMicroUSD: retryCost,
			InputTokens:       exec.InputTokens,
			OutputTokens:      exec.OutputTokens,
			TotalTokens:       totalTokens,
			LatencyMS:         exec.LatencyMS,
			QueueWaitMS:       exec.QueueWaitMS,
		}
		nodes = append(nodes, Node{
			ID:                exec.ExecutionID,
			ExecutionID:       exec.ExecutionID,
			AgentID:           exec.AgentID,
			TaskID:            exec.TaskID,
			Model:             exec.Model,
			Provider:          exec.Provider,
			Status:            exec.Status,
			RetryOf:           exec.RetryOf,
			IsRetry:           isRetry,
			CostMicroUSD:      metrics.CostMicroUSD,
			SavedCostMicroUSD: metrics.SavedCostMicroUSD,
			RetryCostMicroUSD: metrics.RetryCostMicroUSD,
			InputTokens:       metrics.InputTokens,
			OutputTokens:      metrics.OutputTokens,
			TotalTokens:       metrics.TotalTokens,
			LatencyMS:         metrics.LatencyMS,
			QueueWaitMS:       metrics.QueueWaitMS,
			CriticalPath:      critical != nil && critical[exec.ExecutionID],
			FanIn:             fanIn[exec.ExecutionID],
			FanOut:            fanOut[exec.ExecutionID],
			Metrics:           metrics,
		})
	}
	return nodes
}
