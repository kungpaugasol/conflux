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

## Gateway advisory intelligence client (`INTEL_*`)

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `INTEL_ENABLED` | bool | `false` | no | Enables advisory Python routing/embeddings; `false` is Phase 4 deterministic behavior. |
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
