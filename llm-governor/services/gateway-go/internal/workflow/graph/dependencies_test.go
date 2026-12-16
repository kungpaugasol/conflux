package graph

import (
	"reflect"
	"testing"
)

func TestDependencyClosureAndPreservation(t *testing.T) {
	original, err := Build(Input{
		Workflow: Workflow{WorkflowID: "wf-orig"},
		Executions: []Execution{
			gex("a", 0, 1, nil),
			gex("b", 1, 2, func(e *Execution) { e.DependsOn = []string{"a"} }),
			gex("c", 2, 3, func(e *Execution) { e.DependsOn = []string{"b"} }),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := DependencyClosure(original, "c"); !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("closure=%v", got)
	}
	preserved, err := Build(Input{
		Workflow: Workflow{WorkflowID: "wf-preserved"},
		Executions: []Execution{
			gex("a", 0, 1, nil),
			gex("b", 1, 2, func(e *Execution) { e.DependsOn = []string{"a"} }),
			gex("c", 2, 3, func(e *Execution) { e.DependsOn = []string{"a", "b"} }),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !PreservesDependencies(original, preserved) {
		t.Fatal("extra declared dependency should preserve dependencies")
	}
	// Removing a declared dependency fails even though inferred temporal edges exist.
	broken, err := Build(Input{
		Workflow: Workflow{WorkflowID: "wf-broken"},
		Executions: []Execution{
			gex("a", 0, 1, nil),
			gex("b", 1, 2, nil),
			gex("c", 2, 3, nil),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(InferredEdges(broken)) == 0 {
		t.Fatal("expected inferred temporal edges")
	}
	if PreservesDependencies(original, broken) {
		t.Fatal("inferred edges must not prove dependency preservation")
	}
	// Missing node fails.
	missing, err := Build(Input{
		Workflow:   Workflow{WorkflowID: "wf-missing"},
		Executions: []Execution{gex("a", 0, 1, nil), gex("b", 1, 2, func(e *Execution) { e.DependsOn = []string{"a"} })},
	})
	if err != nil {
		t.Fatal(err)
	}
	if PreservesDependencies(original, missing) {
		t.Fatal("missing node must not preserve dependencies")
	}
}
