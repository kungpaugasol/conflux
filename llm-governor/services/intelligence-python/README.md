# Conflux Intelligence Service

ML-backed routing, context optimization, and training/evaluation pipeline for the
Conflux LLM Governor. Exposes HTTP (health/metadata) and gRPC (intelligence
contract) endpoints consumed by `services/gateway-go`.

## Endpoints

- HTTP `GET /healthz`, `GET /readyz` (default `:8081`)
- gRPC `IntelligenceService` (default `:50051`), see `contracts/protobuf/intelligence/v1/intelligence.proto`

## Development

```bash
uv sync --extra dev          # create .venv with pinned deps from uv.lock
uv run pytest -q             # tests
uv run ruff check .          # lint
uv run uvicorn app.main:app --reload --port 8081
```

Python is pinned to 3.11 via `.python-version`. Update dependencies with
`uv lock` and commit the resulting `uv.lock`.
