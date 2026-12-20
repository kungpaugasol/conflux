# Conflux Workflow Intelligence Service

Stateless, deterministic, advisory workflow graph analysis for the Conflux LLM
Governor. The service receives a telemetry-derived workflow graph over gRPC and
returns findings plus optimization recommendations. It never receives or stores
prompt/response content, and metadata strings are treated only as bounded data.

## Endpoints

- HTTP `GET /healthz` (default `:8081`)
- gRPC `conflux.workflow.v1.WorkflowService` over UDS
  (`unix:///run/intel/intel.sock` by default): `AnalyzeWorkflow`, `Health`, and
  a `CompareRuns` stub reserved for Session E.

## Rules and optimization

- `analysis/rules/duplication.py`: duplicate calls and repeated context.
- `analysis/rules/handoffs.py`: pass-through/redundant handoffs, ping-pong, and
  chains that add no distinct work.
- `analysis/rules/dependencies.py`: unnecessary sequencing and simulated
  parallelized critical path.
- `analysis/rules/bottlenecks.py`: critical-path share, long poles, serialized
  fan-in, retry storms, and high queue wait.
- `optimization/`: rule-based recommendations with integer micro-USD pricing
  arithmetic, evidence citations, confidence labeled `rule`, and advisory
  approval/execution modes.

## Development

```bash
uv sync --extra dev
uv run --extra dev pytest -q
uv run --extra dev ruff check .
uv run uvicorn app.main:app --port 8081
```
