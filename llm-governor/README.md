# Conflux LLM Governor

Metadata-driven LLM interceptor and governor. The Go `gateway-go` service is the
silent interceptor in front of upstream providers; `intelligence-python` supplies
ML-backed routing and context optimization over gRPC. See the repository-level
[README](../README.md) for the full architecture pipeline.

## Layout

```
llm-governor/
├── services/
│   ├── gateway-go/         # Go interceptor: intake, governance, routing, cache,
│   │                       # execution, providers, accounting, telemetry, audit
│   └── intelligence-python/# Embeddings, routing inference, optimization, training
├── contracts/protobuf/     # gRPC contracts (intelligence, common)
├── infrastructure/         # docker, kubernetes, helm, monitoring
├── database/               # migrations, schemas
├── benchmarks/             # gateway, routing, caching, streaming, baseline
├── tests/                  # integration, performance, security, end_to_end
├── docs/                   # architecture, api, decisions, benchmarks, deployment
└── scripts/
```

## Quick start

```bash
cp .env.example .env
make up            # docker compose: gateway-go + intelligence-python
```

Gateway health: `GET http://localhost:8080/healthz` · `GET /readyz`
Intelligence health: `GET http://localhost:8081/healthz` · gRPC on `:50051`

## Development

```bash
make proto         # generate Python gRPC stubs
make build         # build Go + byte-compile Python
make test          # go test + pytest
make lint          # go vet + ruff
make check         # acceptance gate (go + python)
```
