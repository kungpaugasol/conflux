# Conflux LLM Governor

Metadata-driven LLM interceptor and governor. The Go `gateway-go` service is the
silent interceptor in front of upstream providers; `intelligence-python` supplies
ML-backed routing and context optimization over gRPC.

## Architecture Pipeline

```
[ Intake Compiler ]
       │
       ▼
 [ Context Optimizer ]
       │
       ▼
 [ Semantic Cache ] ◄───► [ Dynamic Router ]
       │                         │
       ▼                         ▼
[ Execution Guardrails ] ──► [ Model Enclave ]
                                 │
                                 ▼
 [ Telemetry & ML Layer ] ◄──┼── Audit Trail
                                 │
                                 ▼
                    [ Human-in-the-Loop Governor ]
```

| Stage | Responsibility | Go package |
|---|---|---|
| Intake Compiler | Validate structure, strip injections, estimate cost | `internal/intake` |
| Context Optimizer | Prune redundancy, maximize token density | `intelligence-python` (`optimization`) |
| Dynamic Router | Heuristic-ML hybrid model selection | `internal/routing` + `intelligence-python` (`routing`) |
| Execution Guardrails | Circuit breakers on tokens, loops, recursion | `internal/execution` |
| Semantic Cache | Vector-similarity short-circuit | `internal/cache` |
| Telemetry & ML Governance | Audit ledger, adaptive policy loop | `internal/telemetry`, `internal/audit` |

## Layout

```
llm-governor/
├── services/
│   ├── gateway-go/         # Go interceptor (intake, governance, routing, cache,
│   │                       # execution, providers, accounting, telemetry, audit)
│   └── intelligence-python/# Embeddings, routing inference, optimization, training
├── contracts/protobuf/     # gRPC contracts (intelligence, common)
├── infrastructure/         # docker, kubernetes, helm, monitoring
├── database/               # migrations, schemas
├── benchmarks/             # gateway, routing, caching, streaming, baseline
├── tests/                  # integration, performance, security, end_to_end
├── docs/                   # architecture, api, decisions, benchmarks, deployment
└── scripts/
```

## Caching (Phase 6)

- Exact cache (Redis): canonical key includes tenant, effective epoch, requested model, policy version, params/messages; async bounded populate; `X-Governor-Cache: bypass|refresh`.
- Semantic cache (Postgres/pgvector, opt-in per tenant): hard partitions on tenant, epoch, requested model, params, system prompt, history; default threshold `0.95`.
- Invalidation: per-tenant Redis `cache_epoch`; scoped `all|model|policy_version` bumps; model deprecation/policy-version changes bump scoped epochs on config load.
- Background GC deletes expired and stale-epoch semantic rows in bounded batches; cache failures degrade to misses.
- Admin API uses a separate admin key scope (never tenant keys): `POST /admin/cache/invalidate`, `GET /admin/cache/stats?tenant=`.
- Config: `CACHE_*`, `SEMANTIC_*`, `GATEWAY_ADMIN_KEY_SHA256` (see `docs/deployment/configuration.md` and `benchmarks/baseline/phase6.txt`).

## Prerequisites

- Go — version from `services/gateway-go/go.mod` (currently `1.27`)
- Python 3.11 (pinned in `services/intelligence-python/.python-version`)
- [uv](https://docs.astral.sh/uv/) for Python dependency management
- Docker + Docker Compose (optional, for the full stack)

## Dependencies

Python dependencies are declared in `services/intelligence-python/pyproject.toml`
and pinned in the committed `services/intelligence-python/uv.lock`.

```bash
cd services/intelligence-python
uv sync --extra dev        # create .venv from the lockfile
uv run pytest -q           # tests
uv run ruff check .        # lint
```

After changing `pyproject.toml`, refresh and commit the lockfile:

```bash
make uv-lock               # runs `uv lock` in the Python service
```

Go dependencies use the standard module toolchain; run `go mod tidy` in
`services/gateway-go` after adding imports.

## Quick start (full stack)

```bash
cp .env.example .env      # all keys documented in docs/deployment/configuration.md
make up                   # docker compose: gateway-go + intelligence-python
```

Gateway health: `GET http://localhost:8080/healthz` · `GET /readyz`
Intelligence health: `GET http://localhost:8081/healthz` · gRPC on `:50051`

## Development

```bash
make proto                 # regenerate Python gRPC stubs
make build                 # go build + python byte-compile
make test                  # go test + pytest
make lint                  # go vet + ruff
make check                 # acceptance gate (go + python)
make up / make down        # start/stop the compose stack
```

Configuration is environment-variable driven with per-service prefixes
(`GATEWAY_*`, `INTEL_*`). See [`docs/deployment/configuration.md`](docs/deployment/configuration.md).
CI runs `go vet/build/test` and `ruff`/`pytest` on every push and pull request.

## Gateway: run/test

```bash
cd services/gateway-go
go test ./...                              # unit, handler and shutdown tests
go test -bench=BenchmarkChatCompletions -benchmem ./internal/api/handlers
go run ./cmd/gateway                       # serves on GATEWAY_ADDR or GATEWAY_PORT (default :8080)
```

Endpoints: `GET /healthz`, `GET /readyz`, `GET /v1/models`, `POST /v1/chat/completions`.
Configure `GATEWAY_LOG_LEVEL`, timeouts and `GATEWAY_MAX_BODY_BYTES` via environment.
