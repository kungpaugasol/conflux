package graph

import (
	"container/heap"
	"sort"
	"time"
)

// ConcurrencySample is the active execution width at a point in time.
type ConcurrencySample struct {
	Time  time.Time `json:"time"`
	Width int       `json:"width"`
}

// TopologicalOrder returns a deterministic topological order of declared
// dependency edges. Inferred temporal edges are ignored.
func TopologicalOrder(g Graph) ([]string, error) {
	nodes := nodeIDs(g)
	if len(nodes) == 0 {
		return []string{}, nil
	}
	adj, indegree := declaredAdjacency(g)
	ready := &stringHeap{}
	heap.Init(ready)
	for _, id := range nodes {
		if indegree[id] == 0 {
			heap.Push(ready, id)
		}
	}
	order := make([]string, 0, len(nodes))
	for ready.Len() > 0 {
		id := heap.Pop(ready).(string)
		order = append(order, id)
		for _, next := range adj[id] {
			indegree[next]--
			if indegree[next] == 0 {
				heap.Push(ready, next)
			}
		}
	}
	if len(order) != len(nodes) {
		cycle := cyclePath(g)
		return nil, &CycleError{WorkflowID: g.Workflow.WorkflowID, Cycle: cycle}
	}
	return order, nil
}

// Ancestors returns all transitive declared predecessors of id in sorted order.
func Ancestors(g Graph, id string) []string {
	adj, _ := declaredAdjacency(g)
	reverse := make(map[string][]string, len(adj))
	for from, tos := range adj {
		for _, to := range tos {
			reverse[to] = append(reverse[to], from)
		}
	}
	for k := range reverse {
		sort.Strings(reverse[k])
	}
	return reachableSorted(id, reverse)
}

// Descendants returns all transitive declared successors of id in sorted order.
func Descendants(g Graph, id string) []string {
	adj, _ := declaredAdjacency(g)
	return reachableSorted(id, adj)
}

func reachableSorted(start string, adj map[string][]string) []string {
	seen := make(map[string]bool)
	stack := append([]string(nil), adj[start]...)
	for len(stack) > 0 {
		n := len(stack) - 1
		id := stack[n]
		stack = stack[:n]
		if id == start || seen[id] {
			continue
		}
		seen[id] = true
		stack = append(stack, adj[id]...)
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// CriticalPath returns the deterministic longest-latency declared path.
func CriticalPath(g Graph) ([]string, int64) {
	order, err := TopologicalOrder(g)
	if err != nil || len(order) == 0 {
		return nil, 0
	}
	weights := executionLatencyWeights(g)
	adj, _ := declaredAdjacency(g)
	dist := make(map[string]int64, len(order))
	prev := make(map[string]string, len(order))
	for _, id := range order {
		dist[id] = weights[id]
	}
	for _, id := range order {
		for _, next := range adj[id] {
			candidate := dist[id] + weights[next]
			if candidate > dist[next] {
				dist[next] = candidate
				prev[next] = id
			} else if candidate == dist[next] && candidate > 0 {
				if current, ok := prev[next]; !ok || id < current {
					prev[next] = id
				}
			}
		}
	}
	bestID := ""
	best := int64(-1)
	for _, id := range order {
		if dist[id] > best || (dist[id] == best && (bestID == "" || id < bestID)) {
			best = dist[id]
			bestID = id
		}
	}
	if bestID == "" {
		return nil, 0
	}
	path := []string{bestID}
	for {
		p, ok := prev[bestID]
		if !ok || p == "" {
			break
		}
		path = append(path, p)
		bestID = p
	}
	for i, j := 0, len(path)-1; i < j; i, j = i+1, j-1 {
		path[i], path[j] = path[j], path[i]
	}
	return path, best
}

func executionLatencyWeights(g Graph) map[string]int64 {
	out := make(map[string]int64, len(g.Executions))
	for _, exec := range g.Executions {
		latency := exec.LatencyMS
		if latency <= 0 && !exec.StartedAt.IsZero() && !exec.EndedAt.IsZero() && exec.EndedAt.After(exec.StartedAt) {
			latency = exec.EndedAt.Sub(exec.StartedAt).Milliseconds()
		}
		if latency < 0 {
			latency = 0
		}
		out[exec.ExecutionID] = latency
	}
	return out
}

// MaxConcurrency returns the maximum number of simultaneously active executions.
func MaxConcurrency(g Graph) int {
	return ConcurrencyWidth(g)
}

// ConcurrencyWidth returns the maximum simultaneous execution width over time.
func ConcurrencyWidth(g Graph) int {
	maxWidth := 0
	for _, sample := range ConcurrencyTimeline(g) {
		if sample.Width > maxWidth {
			maxWidth = sample.Width
		}
	}
	return maxWidth
}

// ConcurrencyTimeline returns the concurrency width after each interval boundary.
func ConcurrencyTimeline(g Graph) []ConcurrencySample {
	type event struct {
		at    time.Time
		delta int
	}
	events := make([]event, 0, len(g.Executions)*2)
	for _, exec := range g.Executions {
		start, end, ok := ExecutionInterval(exec)
		if !ok {
			continue
		}
		if !end.After(start) {
			end = start.Add(time.Nanosecond)
		}
		events = append(events, event{at: start, delta: 1}, event{at: end, delta: -1})
	}
	sort.Slice(events, func(i, j int) bool {
		if !events[i].at.Equal(events[j].at) {
			return events[i].at.Before(events[j].at)
		}
		return events[i].delta < events[j].delta
	})
	cur := 0
	out := make([]ConcurrencySample, 0, len(events))
	i := 0
	for i < len(events) {
		at := events[i].at
		for i < len(events) && events[i].at.Equal(at) {
			cur += events[i].delta
			i++
		}
		if cur < 0 {
			cur = 0
		}
		out = append(out, ConcurrencySample{Time: at, Width: cur})
	}
	return out
}

// ExecutionInterval returns the execution interval from telemetry timestamps.
func ExecutionInterval(exec Execution) (time.Time, time.Time, bool) {
	start := exec.StartedAt
	if start.IsZero() && exec.LatencyMS > 0 {
		start = exec.EndedAt.Add(-time.Duration(exec.LatencyMS) * time.Millisecond)
	}
	if start.IsZero() {
		return time.Time{}, time.Time{}, false
	}
	end := exec.EndedAt
	if end.IsZero() && exec.LatencyMS > 0 {
		end = start.Add(time.Duration(exec.LatencyMS) * time.Millisecond)
	}
	if end.IsZero() {
		end = start
	}
	return start, end, true
}

// ExecutionsOverlap reports whether two execution intervals overlap in time.
func ExecutionsOverlap(a, b Execution) bool {
	aStart, aEnd, aOK := ExecutionInterval(a)
	bStart, bEnd, bOK := ExecutionInterval(b)
	if !aOK || !bOK {
		return false
	}
	if aStart.Equal(aEnd) {
		return !bEnd.Before(aStart) && !bStart.After(aEnd)
	}
	if bStart.Equal(bEnd) {
		return !aEnd.Before(bStart) && !aStart.After(bEnd)
	}
	return aStart.Before(bEnd) && bStart.Before(aEnd)
}

// FanIn returns the number of distinct declared predecessors of id.
func FanIn(g Graph, id string) int {
	in, _ := fanCounts(g)
	return in[id]
}

// FanOut returns the number of distinct declared successors of id.
func FanOut(g Graph, id string) int {
	_, out := fanCounts(g)
	return out[id]
}

// FanCounts returns distinct declared fan-in and fan-out per node.
func FanCounts(g Graph) (map[string]int, map[string]int) { return fanCounts(g) }

func fanCounts(g Graph) (map[string]int, map[string]int) {
	in := make(map[string]int)
	out := make(map[string]int)
	inSeen := make(map[string]map[string]bool)
	outSeen := make(map[string]map[string]bool)
	for _, edge := range g.Edges {
		if edge.Inferred || edge.Origin == OriginInferred {
			continue
		}
		if outSeen[edge.From] == nil {
			outSeen[edge.From] = make(map[string]bool)
		}
		if !outSeen[edge.From][edge.To] {
			outSeen[edge.From][edge.To] = true
			out[edge.From]++
		}
		if inSeen[edge.To] == nil {
			inSeen[edge.To] = make(map[string]bool)
		}
		if !inSeen[edge.To][edge.From] {
			inSeen[edge.To][edge.From] = true
			in[edge.To]++
		}
	}
	return in, out
}

func nodeIDs(g Graph) []string {
	seen := make(map[string]bool, len(g.Executions))
	out := make([]string, 0, len(g.Executions))
	for _, exec := range g.Executions {
		if exec.ExecutionID == "" || seen[exec.ExecutionID] {
			continue
		}
		seen[exec.ExecutionID] = true
		out = append(out, exec.ExecutionID)
	}
	sort.Strings(out)
	return out
}

func declaredAdjacency(g Graph) (map[string][]string, map[string]int) {
	nodeSet := make(map[string]bool, len(g.Executions))
	for _, exec := range g.Executions {
		nodeSet[exec.ExecutionID] = true
	}
	sets := make(map[string]map[string]bool)
	indegree := make(map[string]int, len(nodeSet))
	for id := range nodeSet {
		indegree[id] = 0
	}
	for _, edge := range g.Edges {
		if edge.Inferred || edge.Origin == OriginInferred {
			continue
		}
		if !nodeSet[edge.From] || !nodeSet[edge.To] || edge.From == edge.To && !nodeSet[edge.From] {
			continue
		}
		if !nodeSet[edge.From] || !nodeSet[edge.To] {
			continue
		}
		if sets[edge.From] == nil {
			sets[edge.From] = make(map[string]bool)
		}
		if !sets[edge.From][edge.To] {
			sets[edge.From][edge.To] = true
			indegree[edge.To]++
		}
	}
	adj := make(map[string][]string, len(sets))
	for from, tos := range sets {
		list := make([]string, 0, len(tos))
		for to := range tos {
			list = append(list, to)
		}
		sort.Strings(list)
		adj[from] = list
	}
	return adj, indegree
}

func detectCycle(g Graph) ([]string, error) {
	if _, err := TopologicalOrder(g); err != nil {
		if ce, ok := err.(*CycleError); ok {
			return ce.Cycle, err
		}
		return cyclePath(g), err
	}
	return nil, nil
}

func cyclePath(g Graph) []string {
	adj, _ := declaredAdjacency(g)
	nodes := nodeIDs(g)
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[string]int, len(nodes))
	stack := make([]string, 0, len(nodes))
	var cycle []string
	var dfs func(string) bool
	dfs = func(id string) bool {
		color[id] = gray
		stack = append(stack, id)
		for _, next := range adj[id] {
			if color[next] == white {
				if dfs(next) {
					return true
				}
			} else if color[next] == gray {
				for i, entry := range stack {
					if entry == next {
						cycle = append([]string(nil), stack[i:]...)
						cycle = append(cycle, next)
						return true
					}
				}
			}
		}
		stack = stack[:len(stack)-1]
		color[id] = black
		return false
	}
	for _, id := range nodes {
		if color[id] == white && dfs(id) {
			break
		}
	}
	if len(cycle) == 0 {
		return nil
	}
	return cycle
}

type stringHeap []string

func (h stringHeap) Len() int           { return len(h) }
func (h stringHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h stringHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *stringHeap) Push(x any)        { *h = append(*h, x.(string)) }
func (h *stringHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// ConcurrencyOverTime is an alias for ConcurrencyTimeline.
func ConcurrencyOverTime(g Graph) []ConcurrencySample { return ConcurrencyTimeline(g) }

// TopologicalOrder returns the deterministic declared topo order.
func (g Graph) TopologicalOrder() ([]string, error) { return TopologicalOrder(g) }

// Ancestors returns transitive declared predecessors.
func (g Graph) Ancestors(id string) []string { return Ancestors(g, id) }

// Descendants returns transitive declared successors.
func (g Graph) Descendants(id string) []string { return Descendants(g, id) }

// ConcurrencyWidth returns the maximum simultaneous execution width.
func (g Graph) ConcurrencyWidth() int { return ConcurrencyWidth(g) }

// MaxConcurrency returns the maximum simultaneous execution width.
func (g Graph) MaxConcurrency() int { return MaxConcurrency(g) }

// FanIn returns distinct declared predecessors of id.
func (g Graph) FanIn(id string) int { return FanIn(g, id) }

// FanOut returns distinct declared successors of id.
func (g Graph) FanOut(id string) int { return FanOut(g, id) }
