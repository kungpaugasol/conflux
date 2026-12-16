// Package telemetry provides workflow cost attribution and low-cardinality
// Prometheus metrics.
package telemetry

import (
	"errors"
	"fmt"
	"sort"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/graph"
)

// Aggregate holds integer workflow metrics in micro-USD and milliseconds.
type Aggregate struct {
	CostMicroUSD      int64 `json:"cost_micro_usd"`
	SavedCostMicroUSD int64 `json:"saved_cost_micro_usd"`
	RetryCostMicroUSD int64 `json:"retry_cost_micro_usd"`
	InputTokens       int64 `json:"input_tokens"`
	OutputTokens      int64 `json:"output_tokens"`
	TotalTokens       int64 `json:"total_tokens"`
	LatencyMS         int64 `json:"latency_ms"`
	Executions        int   `json:"executions"`
	FailedExecutions  int   `json:"failed_executions"`
	Retries           int   `json:"retries"`
	CacheHits         int   `json:"cache_hits"`
}

func (a *Aggregate) add(exec graph.Execution, retryCost int64) {
	a.CostMicroUSD += exec.CostMicroUSD
	a.SavedCostMicroUSD += exec.SavedCostMicroUSD
	a.RetryCostMicroUSD += retryCost
	a.InputTokens += exec.InputTokens
	a.OutputTokens += exec.OutputTokens
	a.TotalTokens += exec.InputTokens + exec.OutputTokens
	a.LatencyMS += exec.LatencyMS
	a.Executions++
	if exec.Status == graph.ExecutionFailed || exec.Status == graph.ExecutionCancelled || exec.Status == graph.ExecutionTimedOut {
		a.FailedExecutions++
	}
	if isRetry(exec) {
		a.Retries++
	}
	if isCacheHit(exec) {
		a.CacheHits++
	}
}

// WorkflowAttribution is the per-workflow cost rollup.
type WorkflowAttribution struct {
	TenantID   string `json:"tenant_id"`
	WorkflowID string `json:"workflow_id"`
	Aggregate
}

// AgentAttribution is the per-agent cost rollup.
type AgentAttribution struct {
	TenantID   string `json:"tenant_id"`
	WorkflowID string `json:"workflow_id"`
	AgentID    string `json:"agent_id"`
	Aggregate
}

// TaskAttribution is the per-task cost rollup with retry costs attributed to
// the originating task.
type TaskAttribution struct {
	TenantID   string `json:"tenant_id"`
	WorkflowID string `json:"workflow_id"`
	AgentID    string `json:"agent_id"`
	TaskID     string `json:"task_id"`
	Aggregate
}

// Attribution is the complete telemetry-derived workflow cost rollup.
type Attribution struct {
	TenantID   string             `json:"tenant_id"`
	WorkflowID string             `json:"workflow_id"`
	Workflow   Aggregate          `json:"workflow"`
	Agents     []AgentAttribution `json:"agents"`
	Tasks      []TaskAttribution  `json:"tasks"`
}

// UsageRecord is one usage record in integer micro-USD for conservation checks.
type UsageRecord struct {
	RequestID         string `json:"request_id,omitempty"`
	TenantID          string `json:"tenant_id,omitempty"`
	WorkflowID        string `json:"workflow_id,omitempty"`
	CostMicroUSD      int64  `json:"cost_micro_usd"`
	SavedCostMicroUSD int64  `json:"saved_cost_micro_usd,omitempty"`
	PromptTokens      int64  `json:"prompt_tokens,omitempty"`
	CompletionTokens  int64  `json:"completion_tokens,omitempty"`
	LatencyMS         int64  `json:"latency_ms,omitempty"`
}

// ErrConservation indicates execution, workflow, and usage-record totals differ.
var ErrConservation = errors.New("workflow telemetry: cost conservation violated")

// AttributeCost computes per-workflow, per-agent, and per-task attribution.
func AttributeCost(g graph.Graph) Attribution {
	return AttributeExecutions(g.Workflow, g.Executions)
}

// AttributeExecutions computes attribution from a workflow and execution set.
func AttributeExecutions(workflow graph.Workflow, executions []graph.Execution) Attribution {
	out := Attribution{
		TenantID:   workflow.TenantID,
		WorkflowID: workflow.WorkflowID,
	}
	byID := make(map[string]graph.Execution, len(executions))
	for _, exec := range executions {
		byID[exec.ExecutionID] = exec
	}
	agents := make(map[string]*AgentAttribution)
	tasks := make(map[string]*TaskAttribution)
	for _, exec := range executions {
		retry := int64(0)
		if isRetry(exec) {
			retry = exec.CostMicroUSD
		}
		out.Workflow.add(exec, retry)

		agentKey := exec.AgentID
		if agent, ok := agents[agentKey]; ok {
			agent.add(exec, retry)
		} else {
			agent = &AgentAttribution{TenantID: workflow.TenantID, WorkflowID: workflow.WorkflowID, AgentID: exec.AgentID}
			agent.add(exec, retry)
			agents[agentKey] = agent
		}

		originTask, originAgent := originatingTask(exec, byID)
		if originAgent == "" {
			originAgent = exec.AgentID
		}
		taskKey := originAgent + "\x00" + originTask
		if task, ok := tasks[taskKey]; ok {
			task.add(exec, retry)
		} else {
			task = &TaskAttribution{
				TenantID: workflow.TenantID, WorkflowID: workflow.WorkflowID,
				AgentID: originAgent, TaskID: originTask,
			}
			task.add(exec, retry)
			tasks[taskKey] = task
		}
	}
	for _, agent := range agents {
		out.Agents = append(out.Agents, *agent)
	}
	sort.Slice(out.Agents, func(i, j int) bool { return out.Agents[i].AgentID < out.Agents[j].AgentID })
	for _, task := range tasks {
		out.Tasks = append(out.Tasks, *task)
	}
	sort.Slice(out.Tasks, func(i, j int) bool {
		if out.Tasks[i].AgentID != out.Tasks[j].AgentID {
			return out.Tasks[i].AgentID < out.Tasks[j].AgentID
		}
		return out.Tasks[i].TaskID < out.Tasks[j].TaskID
	})
	return out
}

func originatingTask(exec graph.Execution, byID map[string]graph.Execution) (string, string) {
	cur := exec
	visited := map[string]bool{exec.ExecutionID: true}
	origin := exec
	for cur.RetryOf != "" {
		if visited[cur.RetryOf] {
			break
		}
		next, ok := byID[cur.RetryOf]
		if !ok {
			break
		}
		visited[next.ExecutionID] = true
		origin = next
		cur = next
	}
	taskID := origin.TaskID
	if taskID == "" {
		taskID = exec.TaskID
	}
	agentID := origin.AgentID
	if agentID == "" {
		agentID = exec.AgentID
	}
	return taskID, agentID
}

func isRetry(exec graph.Execution) bool {
	return exec.RetryOf != "" || exec.Status == graph.ExecutionRetried
}

func isCacheHit(exec graph.Execution) bool {
	return exec.CacheHit || (exec.SavedCostMicroUSD > 0 && exec.CostMicroUSD == 0)
}

// SumExecutionCost returns the integer micro-USD sum of execution costs.
func SumExecutionCost(executions []graph.Execution) int64 {
	var sum int64
	for _, exec := range executions {
		sum += exec.CostMicroUSD
	}
	return sum
}

// SumUsageRecordCost returns the integer micro-USD sum of usage records.
func SumUsageRecordCost(records []UsageRecord) int64 {
	var sum int64
	for _, record := range records {
		sum += record.CostMicroUSD
	}
	return sum
}

// CheckConservation verifies execution cost == workflow cost == usage records.
func CheckConservation(g graph.Graph, records []UsageRecord) error {
	attribution := AttributeCost(g)
	execTotal := SumExecutionCost(g.Executions)
	attributionWorkflow := attribution.Workflow.CostMicroUSD
	usageTotal := SumUsageRecordCost(records)
	if execTotal != attributionWorkflow || attributionWorkflow != usageTotal {
		return fmt.Errorf("%w: executions=%d workflow=%d usage_records=%d",
			ErrConservation, execTotal, attributionWorkflow, usageTotal)
	}
	var taskTotal, agentTotal int64
	for _, task := range attribution.Tasks {
		taskTotal += task.CostMicroUSD
	}
	for _, agent := range attribution.Agents {
		agentTotal += agent.CostMicroUSD
	}
	if taskTotal != attributionWorkflow || agentTotal != attributionWorkflow {
		return fmt.Errorf("%w: tasks=%d agents=%d workflow=%d",
			ErrConservation, taskTotal, agentTotal, attributionWorkflow)
	}
	return nil
}
