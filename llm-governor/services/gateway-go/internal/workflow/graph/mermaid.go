package graph

import (
	"fmt"
	"strings"
)

// Mermaid renders the graph as a deterministic Mermaid flowchart.
func Mermaid(g Graph) string {
	var b strings.Builder
	b.WriteString("flowchart TD\n")
	alias := make(map[string]string, len(g.Executions))
	for i, exec := range g.Executions {
		id := fmt.Sprintf("n%d", i)
		alias[exec.ExecutionID] = id
		label := fmt.Sprintf("%s<br/>agent:%s task:%s<br/>status:%s cost:%d latency:%dms",
			escapeMermaid(exec.ExecutionID), escapeMermaid(exec.AgentID), escapeMermaid(exec.TaskID),
			escapeMermaid(string(exec.Status)), exec.CostMicroUSD, exec.LatencyMS)
		if exec.CacheHit || exec.SavedCostMicroUSD > 0 {
			label += fmt.Sprintf("<br/>cache_hit saved:%d", exec.SavedCostMicroUSD)
		}
		fmt.Fprintf(&b, "  %s[\"%s\"]\n", id, label)
	}
	for _, edge := range g.Edges {
		from, okFrom := alias[edge.From]
		to, okTo := alias[edge.To]
		if !okFrom || !okTo {
			continue
		}
		label := string(edge.Type)
		if edge.Inferred || edge.Origin == OriginInferred {
			fmt.Fprintf(&b, "  %s -.->|inferred %s| %s\n", from, escapeMermaid(label), to)
		} else {
			fmt.Fprintf(&b, "  %s -->|%s| %s\n", from, escapeMermaid(label), to)
		}
	}
	if len(g.CriticalPath) > 0 {
		classes := make([]string, 0, len(g.CriticalPath))
		for _, id := range g.CriticalPath {
			if a, ok := alias[id]; ok {
				classes = append(classes, a)
			}
		}
		if len(classes) > 0 {
			fmt.Fprintf(&b, "  class %s critical_path\n", strings.Join(classes, ","))
		}
	}
	b.WriteString("  classDef critical_path fill:#fde68a,stroke:#b45309,stroke-width:2px\n")
	return b.String()
}

func escapeMermaid(value string) string {
	value = strings.ReplaceAll(value, `"`, `&quot;`)
	value = strings.ReplaceAll(value, "\n", " ")
	value = strings.ReplaceAll(value, "\r", " ")
	return strings.ReplaceAll(value, "<", "&lt;")
}
