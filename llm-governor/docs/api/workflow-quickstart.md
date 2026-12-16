# Workflow Intelligence Quickstart

Workflow tracking is optional and advisory; requests without headers behave as before.

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://gateway-go:8080/v1",
    api_key="YOUR_TENANT_KEY",
    default_headers={
        "X-Workflow-ID": "wf-research-001",
        "X-Task-ID": "task-draft-1",
        "X-Agent-ID": "agent-writer",
        "X-Parent-Execution-ID": "exec-parent",
        "X-Execution-ID": "exec-draft-1",
    },
)
response = client.chat.completions.create(
    model="fast",
    messages=[{"role": "user", "content": "Summarize the ticket."}],
)
print(response.choices[0].message.content)
```

Explicit agent events are batched, validated, and idempotent by `event_id`:

```bash
curl -X POST "http://gateway-go:8080/api/v1/workflows/wf-research-001/events" \
  -H "Authorization: Bearer $TENANT_KEY" -H "Content-Type: application/json" \
  -d '{"events":[
    {"event_id":"evt-1","event_type":"execution.start","execution_id":"exec-draft-1","task_id":"task-draft-1","agent_id":"agent-writer","status":"running","timestamp":"2026-01-02T03:04:05Z"},
    {"event_id":"evt-2","event_type":"execution.end","execution_id":"exec-draft-1","task_id":"task-draft-1","agent_id":"agent-writer","status":"completed","cost_micro_usd":1250,"timestamp":"2026-01-02T03:04:07Z"}
  ]}'
```

Read state via `GET /api/v1/workflows/{id}`, `GET /api/v1/workflows/{id}/executions`,
and `GET /api/v1/workflows?limit=50&cursor=...`. Advisory analysis uses
`POST /api/v1/workflows/{id}/analyze` and `/evaluate`; if Python is unavailable
only those endpoints return `503` while ingestion and reads continue.
