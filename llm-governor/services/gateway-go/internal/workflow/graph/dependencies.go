package graph

import "sort"

// DependencyClosure returns the sorted set of the supplied node IDs and all
// transitive declared dependencies (predecessors). Inferred edges are ignored.
func DependencyClosure(g Graph, ids ...string) []string {
	adj := declaredReachability(g)
	seen := make(map[string]bool)
	for _, id := range ids {
		if id == "" {
			continue
		}
		if !seen[id] {
			seen[id] = true
		}
		for _, dep := range reachablePredecessors(id, adj) {
			seen[dep] = true
		}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// PreservesDependencies reports whether the proposed graph preserves every
// declared reachability relation (dependency closure) of the original graph.
// Inferred temporal edges never count as proof of preservation or independence.
func PreservesDependencies(original, proposed Graph) bool {
	originalNodes := make(map[string]bool, len(original.Executions))
	for _, exec := range original.Executions {
		originalNodes[exec.ExecutionID] = true
	}
	proposedNodes := make(map[string]bool, len(proposed.Executions))
	for _, exec := range proposed.Executions {
		proposedNodes[exec.ExecutionID] = true
	}
	for id := range originalNodes {
		if !proposedNodes[id] {
			return false
		}
	}
	originalReach := declaredReachability(original)
	proposedReach := declaredReachability(proposed)
	for id := range originalNodes {
		required := closureFrom(id, originalReach)
		preserved := closureFrom(id, proposedReach)
		for target := range required {
			if !preserved[target] {
				return false
			}
		}
	}
	return true
}

func declaredReachability(g Graph) map[string][]string {
	sets := make(map[string]map[string]bool)
	for _, edge := range g.Edges {
		if edge.Inferred || edge.Origin == OriginInferred {
			continue
		}
		if edge.From == "" || edge.To == "" {
			continue
		}
		if sets[edge.From] == nil {
			sets[edge.From] = make(map[string]bool)
		}
		sets[edge.From][edge.To] = true
	}
	out := make(map[string][]string, len(sets))
	for from, tos := range sets {
		list := make([]string, 0, len(tos))
		for to := range tos {
			list = append(list, to)
		}
		sort.Strings(list)
		out[from] = list
	}
	return out
}

func closureFrom(start string, adj map[string][]string) map[string]bool {
	seen := make(map[string]bool)
	stack := append([]string(nil), adj[start]...)
	for len(stack) > 0 {
		n := len(stack) - 1
		id := stack[n]
		stack = stack[:n]
		if seen[id] {
			continue
		}
		seen[id] = true
		stack = append(stack, adj[id]...)
	}
	return seen
}

func reachablePredecessors(id string, adj map[string][]string) []string {
	reverse := make(map[string][]string)
	for from, tos := range adj {
		for _, to := range tos {
			reverse[to] = append(reverse[to], from)
		}
	}
	seen := make(map[string]bool)
	stack := append([]string(nil), reverse[id]...)
	for len(stack) > 0 {
		n := len(stack) - 1
		cur := stack[n]
		stack = stack[:n]
		if seen[cur] || cur == id {
			continue
		}
		seen[cur] = true
		stack = append(stack, reverse[cur]...)
	}
	out := make([]string, 0, len(seen))
	for cur := range seen {
		out = append(out, cur)
	}
	sort.Strings(out)
	return out
}

// DeclaredEdges returns declared edges in canonical order.
func DeclaredEdges(g Graph) []Edge { return declaredEdges(g) }

// InferredEdges returns inferred edges in canonical order.
func InferredEdges(g Graph) []Edge { return inferredEdges(g) }

// DependencyClosure returns the closure for ids on g.
func (g Graph) DependencyClosure(ids ...string) []string { return DependencyClosure(g, ids...) }

// PreservesDependencies reports dependency preservation from g to proposed.
func (g Graph) PreservesDependencies(proposed Graph) bool {
	return PreservesDependencies(g, proposed)
}
