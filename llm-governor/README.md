# Conflux LLM Governor

Metadata-driven LLM interceptor and governor. See the repository-level
[README](../README.md) for the full architecture pipeline.

## Layout

```
llm-governor/
├── apps/gateway/        # FastAPI entrypoint
├── packages/            # Core pipeline components
├── ml/                  # Datasets, features, training, evaluation, models
├── infrastructure/      # Docker, Kubernetes, Helm
├── tests/               # Unit, integration, performance, security
├── benchmarks/
└── docs/
```

## Quick start

```bash
pip install -e ".[dev]"
uvicorn apps.gateway.main:app --port 8080
```

Health probes: `GET /healthz`, `GET /readyz`.
