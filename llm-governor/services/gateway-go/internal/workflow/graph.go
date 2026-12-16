package workflow

import "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/graph"

func (s *Service) buildGraphLocked(rec *record) (Graph, error) {
	state := s.deriveLocked(rec)
	executions := make([]Execution, 0, len(state.executions))
	for _, exec := range state.executions {
		executions = append(executions, cloneExecution(exec))
	}
	edges := make([]Edge, 0, len(state.edges))
	for _, edge := range state.edges {
		edges = append(edges, edge)
	}
	events := make([]Event, 0, len(rec.events))
	for _, ev := range rec.events {
		events = append(events, ev)
	}
	return graph.Build(graph.Input{
		Workflow:   state.workflow,
		Executions: executions,
		Edges:      edges,
		Events:     events,
	})
}

// HashGraph returns the canonical graph hash.
func HashGraph(g Graph) string { return graph.Hash(g) }

// PreservesDependencies re-exports the graph dependency-preservation check.
func PreservesDependencies(original, proposed Graph) bool {
	return graph.PreservesDependencies(original, proposed)
}
