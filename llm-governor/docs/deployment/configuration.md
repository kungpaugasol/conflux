# Configuration

Conflux services are configured exclusively through environment variables. The
convention is one prefix per service:

| Service | Prefix | Source of truth |
|---|---|---|
| `gateway-go` | `GATEWAY_*` | `services/gateway-go/internal/config` |
| `intelligence-python` | `INTEL_*` | `services/intelligence-python/app/config.py` |

A template with every key lives at the repository root in
[`.env.example`](../../.env.example). Docker Compose sets these variables
explicitly (see [`docker-compose.yml`](../../docker-compose.yml)).

## Precedence

1. Explicit process environment (Compose `environment:`, shell `export`).
2. `.env` file next to the service, for local (non-Docker) development only.
3. Built-in defaults in the code.

An empty (`""`) value is treated as unset, so the default applies.

## Gateway (`gateway-go`)

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `GATEWAY_ADDR` | string `[host]:port` | `:8080` | no | HTTP listen address. `:8080` binds all interfaces. |
| `GATEWAY_INTELLIGENCE_GRPC_ADDR` | string `host:port` | `localhost:50051` | no | Upstream intelligence gRPC target. |
| `GATEWAY_SHUTDOWN_TIMEOUT` | Go duration | `10s` | no | Graceful shutdown deadline; must be positive. |

## Gateway enforcement stores (`BUDGET_*` / `RATELIMIT_*`)

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `BUDGET_STORE` | enum | `memory` | no | Budget store backend: `memory` or `redis`. Redis errors fail closed with HTTP 503 `budget_unavailable`. |
| `BUDGET_REDIS_ADDR` | string | `localhost:6379` | no | Redis address for budget reservations when `BUDGET_STORE=redis`. |
| `BUDGET_KEY_PREFIX` | string | `conflux:budget:` | no | Redis key namespace prefix for budget state. |
| `BUDGET_OP_TIMEOUT` | Go duration | `50ms` | no | Per-operation Redis deadline; must be positive. |
| `BUDGET_RESERVATION_TTL` | Go duration | `5m` | no | Reservation record TTL; expired reservations are reclaimed by the sweeper. |
| `BUDGET_SWEEP_INTERVAL` | Go duration | `30s` | no | Background expired-reservation sweeper interval. |
| `BUDGET_POOL_SIZE` | int | `16` | no | Budget Redis connection pool size bound. |
| `RATELIMIT_STORE` | enum | `memory` | no | Rate-limit backend: `memory` or `redis`. Redis errors fall back to local per-node limits. |
| `RATELIMIT_REDIS_ADDR` | string | `localhost:6379` | no | Redis address for token buckets when `RATELIMIT_STORE=redis`. |
| `RATELIMIT_KEY_PREFIX` | string | `conflux:ratelimit:` | no | Redis key namespace prefix for token buckets. |
| `RATELIMIT_OP_TIMEOUT` | Go duration | `50ms` | no | Per-operation Redis deadline; must be positive. |
| `RATELIMIT_POOL_SIZE` | int | `16` | no | Rate-limit Redis connection pool size bound. |

## Gateway exact cache (`CACHE_*`)

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `CACHE_ENABLED` | bool | `true` | no | Enables exact caching and the Redis epoch tracker. Cache errors degrade to misses. |
| `CACHE_REDIS_ADDR` | string | `localhost:6379` | no | Redis address for exact entries and per-tenant epochs. |
| `CACHE_KEY_PREFIX` | string | `conflux:cache:exact:` | no | Exact entry key prefix. |
| `CACHE_EPOCH_PREFIX` | string | `conflux:cache:epoch:` | no | Per-tenant epoch key prefix. |
| `CACHE_EPOCH` | string | `1` | no | Base epoch used when a tenant has no Redis epoch value yet. |
| `CACHE_TTL` | Go duration | `5m` | no | Default entry TTL; per-tenant override `cache_ttl_seconds`. |
| `CACHE_GC_INTERVAL` | Go duration | `1m` | no | Background semantic GC tick interval. |
| `CACHE_GC_BATCH` | int | `500` | no | Max rows deleted per tenant per bounded GC batch. |

## Gateway admin scope

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `GATEWAY_ADMIN_KEY_SHA256` | csv hex | none | no | Comma-separated 64-hex SHA-256 admin key hashes. Admin endpoints reject tenant keys; empty disables them (403). |
| `GATEWAY_ADMIN_API_KEY` | string | none | no | Optional plaintext admin key hashed at load; prefer `GATEWAY_ADMIN_KEY_SHA256`. |

Admin endpoints: `POST /admin/cache/invalidate` (`{"tenant","scope":"all|model|policy_version","target"|"model"|"policy_version"}`) and `GET /admin/cache/stats?tenant=` (hits, misses, bypass, skip_reasons, saved_cost_estimate in micro-USD).

## Gateway semantic cache (`SEMANTIC_*`)

Semantic cache is opt-in per tenant (`cache_semantic_enabled` or nested
`cache.semantic.enabled`, default `false`). The global switch must also be on.
Migrations are plain SQL in `database/migrations`, applied by the minimal Go
runner `go run ./cmd/migrate -dsn "$SEMANTIC_POSTGRES_DSN" -dir database/migrations`
(idempotent via `schema_migrations`). In Compose the fresh Postgres volume also
applies the migrations directory at initdb time.

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `SEMANTIC_ENABLED` | bool | `false` | no | Enables the semantic cache runtime. |
| `SEMANTIC_POSTGRES_DSN` | string (DSN) | none | when enabled | Postgres/pgvector DSN. Gateway starts without Postgres; lookups degrade to misses. |
| `SEMANTIC_THRESHOLD` | float | `0.95` | no | Default cosine similarity threshold in `(0,1]`. Per-tenant override: `cache_semantic_threshold` / `cache.semantic.threshold`. |
| `SEMANTIC_EMBED_TIMEOUT` | Go duration | `23ms` | no | Per-call embed deadline (`Embed` RPC); derived from Phase 5 real UDS p99 22.5327ms rounded up, capped at 25ms. |
| `SEMANTIC_SEARCH_TIMEOUT` | Go duration | `50ms` | no | Postgres vector-search deadline. |
| `SEMANTIC_POPULATE_QUEUE` | int | `256` | no | Bounded async populate queue capacity. |
| `SEMANTIC_POPULATE_WORKERS` | int | `2` | no | Async populate worker count. |
| `SEMANTIC_POOL_SIZE` | int | `8` | no | pgx pool size bound. |

## Gateway advisory intelligence client (`INTEL_*`)

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `INTEL_ENABLED` | bool | `false` | no | Enables advisory Python routing/embeddings; `false` is Phase 4 deterministic behavior. |
| `ADVISOR_MODE` | off\|shadow\|active | `off` | no | `off` skips advisor calls; `shadow` calls advisor and records recommendation/confidence/counterfactual cost without changing served model; `active` lets a confident advisor pick the model. |
| `INTEL_ADDR` | string | `unix:///run/intel/intel.sock` | no | Advisory gRPC target; `unix:///path` or `tcp://host:port`. |
| `INTEL_ROUTE_TIMEOUT` | Go duration | `20ms` | no | Per-call `RecommendRoute` deadline. |
| `INTEL_EMBED_TIMEOUT` | Go duration | `100ms` | no | Per-call `Embed` deadline. |
| `INTEL_MAX_INFLIGHT` | int | `64` | no | Advisory semaphore size; excess calls skip Python immediately. |

## Intelligence (`intelligence-python`)

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `INTEL_ENVIRONMENT` | string | `development` | no | Environment label surfaced on `/readyz`. |
| `INTEL_HOST` | string | `0.0.0.0` | no | HTTP bind host. |
| `INTEL_HTTP_PORT` | int | `8081` | no | HTTP port. |
| `INTEL_GRPC_PORT` | int | `50051` | no | gRPC `IntelligenceService` port. |
| `INTEL_GRPC_WORKERS` | int | `8` | no | gRPC worker threadpool size. |
| `INTEL_GATEWAY_URL` | string (URL) | `http://gateway-go:8080` | no | Base URL for callbacks to the gateway. |
| `INTEL_GRPC_ADDR` | string | `unix:///run/intel/intel.sock` | no | gRPC bind address (`unix:///path` or `tcp://host:port`). |
| `EMBED_BACKEND` | enum | `fake` | no | Embedding backend (`fake`, `onnx`, `real`). |
| `EMBED_DIM` | int | `384` | no | Embedding dimensionality. |

## Gateway observability and audit (`EVENT_*` / `AUDIT_*`)

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `EVENT_QUEUE_SIZE` | int | `4096` | no | Bounded non-blocking event queue capacity. |
| `EVENT_WAL_MAX_BYTES` | int | `268435456` | no | Local segmented WAL total byte bound. |
| `EVENT_FSYNC_INTERVAL` | Go duration | `50ms` | no | WAL group-commit fsync interval. |
| `AUDIT_WAL_DIR` | string | `/var/lib/conflux/audit-wal` | no | Local WAL directory; logged at startup. |
| `AUDIT_POSTGRES_DSN` | string (DSN) | `SEMANTIC_POSTGRES_DSN` | no | Postgres DSN for event shipping and config snapshots. |
| `AUDIT_FAILURE_MODE` | enum | `degrade` | no | `degrade` drops with counters; `fail_closed` rejects with 503 `audit_unavailable` before provider calls. Set `fail_closed` for regulated environments. |
| `EXECUTION_EVENT_RETENTION_DAYS` | int | `90` | no | Execution event partition retention window. |
| `AUDIT_RETENTION_DAYS` | int | `365` | no | Audit-class retention window. |
| `GATEWAY_BUILD` | string | `dev` | no | Gateway build version recorded in event versions. |
| `AUDIT_SIGNING_KEY_PATH` | string (path) | unset | no | Ed25519 private key file for checkpoints/anchors; never stored in DB or logged. |
| `AUDIT_KEYRING_PATH` | string (path) | unset | no | Public keyring file or directory for rotation-aware verification. |
| `AUDIT_CHECKPOINT_EVERY_ENTRIES` | int | `1000` | no | Per-tenant checkpoint entry-count trigger. |
| `AUDIT_CHECKPOINT_INTERVAL` | Go duration | `60s` | no | Per-tenant checkpoint time trigger. |
| `ANCHOR_INTERVAL` | Go duration | `60s` | no | External Merkle anchor interval. |
| `ANCHOR_SINK` | enum | `stdout` (or `file` if path set) | no | Anchor sink: `file` (`O_APPEND`) or `stdout`; must live outside the database host. |
| `ANCHOR_FILE_PATH` | string (path) | unset | no | Append-only anchor file path when `ANCHOR_SINK=file`. |

## Gateway metrics and traces (`METRICS_*` / `OTEL_*`)

Metrics are served at `GET /metrics` in Prometheus format. Traces are exported over OTLP gRPC only when `OTEL_EXPORTER_OTLP_ENDPOINT` is non-empty; otherwise the tracer is a no-op. Default sampling is 1% (`OTEL_TRACES_SAMPLER_ARG=0.01`). `docker compose --profile observability up` starts Prometheus, Grafana, and Jaeger.

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `METRICS_TENANT_LABEL` | bool | `false` | no | Adds optional `tenant_id` label; OFF by default for bounded cardinality. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | string | unset | no | OTLP gRPC trace endpoint; unset disables tracing (no-op tracer). |
| `OTEL_TRACES_SAMPLER_ARG` | float `[0,1]` | `0.01` | no | Root span sampling ratio. |
| `OTEL_SERVICE_NAME` | string | `gateway-go` | no | Exported service name. |
| `OTEL_EXPORTER_OTLP_INSECURE` | bool | auto | no | Plaintext OTLP transport override. |

Trace attributes are `request_id`, `tenant_id`, `provider`, `model`, `cache_outcome`, and `decision_strategy`; prompt/response content, API keys, and Authorization headers are never recorded. Prometheus carries low-cardinality runtime health only; per-tenant accounting lives in Postgres (`tenant_spend_daily`). See `docs/decisions/metrics-boundaries.md`.

## Examples

Local (both services in Docker):

```bash
cp .env.example .env
make up
```

Local Python service only (from `services/intelligence-python`):

```bash
INTEL_ENVIRONMENT=local INTEL_HTTP_PORT=8081 uv run uvicorn app.main:app
```

Local gateway only (from `services/gateway-go`):

```bash
GATEWAY_ADDR=:8080 GATEWAY_SHUTDOWN_TIMEOUT=5s go run ./cmd/gateway
```
