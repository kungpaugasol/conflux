package workflow

// Transition result codes.
const (
	TransitionAllowed   = "allowed"
	TransitionSameState = "same_state"
	TransitionIllegal   = "illegal"
)

var workflowTransitions = map[WorkflowStatus]map[WorkflowStatus]string{
	WorkflowCreated: {
		WorkflowCreated:   TransitionSameState,
		WorkflowRunning:   TransitionAllowed,
		WorkflowCompleted: TransitionAllowed,
		WorkflowFailed:    TransitionAllowed,
		WorkflowCancelled: TransitionAllowed,
		WorkflowTimedOut:  TransitionAllowed,
	},
	WorkflowRunning: {
		WorkflowRunning:   TransitionSameState,
		WorkflowCompleted: TransitionAllowed,
		WorkflowFailed:    TransitionAllowed,
		WorkflowCancelled: TransitionAllowed,
		WorkflowTimedOut:  TransitionAllowed,
	},
	WorkflowCompleted: {
		WorkflowCompleted: TransitionSameState,
	},
	WorkflowFailed: {
		WorkflowFailed: TransitionSameState,
	},
	WorkflowCancelled: {
		WorkflowCancelled: TransitionSameState,
	},
	WorkflowTimedOut: {
		WorkflowTimedOut: TransitionSameState,
	},
}

var executionTransitions = map[ExecutionStatus]map[ExecutionStatus]string{
	ExecutionPending: {
		ExecutionPending:     TransitionSameState,
		ExecutionRunning:     TransitionAllowed,
		ExecutionCompleted:   TransitionAllowed,
		ExecutionFailed:      TransitionAllowed,
		ExecutionSkipped:     TransitionAllowed,
		ExecutionConditional: TransitionAllowed,
		ExecutionRetried:     TransitionAllowed,
		ExecutionCancelled:   TransitionAllowed,
		ExecutionTimedOut:    TransitionAllowed,
	},
	ExecutionRunning: {
		ExecutionRunning:     TransitionSameState,
		ExecutionCompleted:   TransitionAllowed,
		ExecutionFailed:      TransitionAllowed,
		ExecutionSkipped:     TransitionAllowed,
		ExecutionConditional: TransitionAllowed,
		ExecutionRetried:     TransitionAllowed,
		ExecutionCancelled:   TransitionAllowed,
		ExecutionTimedOut:    TransitionAllowed,
	},
	ExecutionCompleted:   {ExecutionCompleted: TransitionSameState},
	ExecutionFailed:      {ExecutionFailed: TransitionSameState},
	ExecutionSkipped:     {ExecutionSkipped: TransitionSameState},
	ExecutionConditional: {ExecutionConditional: TransitionSameState},
	ExecutionRetried:     {ExecutionRetried: TransitionSameState},
	ExecutionCancelled:   {ExecutionCancelled: TransitionSameState},
	ExecutionTimedOut:    {ExecutionTimedOut: TransitionSameState},
}

// CanTransitionWorkflow reports whether a workflow state transition is legal.
func CanTransitionWorkflow(from, to WorkflowStatus) string {
	if next, ok := workflowTransitions[from]; ok {
		if result, ok := next[to]; ok {
			return result
		}
	}
	return TransitionIllegal
}

// CanTransitionExecution reports whether an execution state transition is legal.
func CanTransitionExecution(from, to ExecutionStatus) string {
	if next, ok := executionTransitions[from]; ok {
		if result, ok := next[to]; ok {
			return result
		}
	}
	return TransitionIllegal
}

// WorkflowTerminal reports whether a workflow status is terminal.
func WorkflowTerminal(status WorkflowStatus) bool {
	switch status {
	case WorkflowCompleted, WorkflowFailed, WorkflowCancelled, WorkflowTimedOut:
		return true
	default:
		return false
	}
}

// ExecutionTerminal reports whether an execution status is terminal.
func ExecutionTerminal(status ExecutionStatus) bool {
	switch status {
	case ExecutionCompleted, ExecutionFailed, ExecutionSkipped, ExecutionConditional,
		ExecutionRetried, ExecutionCancelled, ExecutionTimedOut:
		return true
	default:
		return false
	}
}
