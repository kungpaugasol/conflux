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

## Intelligence (`intelligence-python`)

| Key | Type | Default | Required | Description |
|---|---|---|---|---|
| `INTEL_ENVIRONMENT` | string | `development` | no | Environment label surfaced on `/readyz`. |
| `INTEL_HOST` | string | `0.0.0.0` | no | HTTP bind host. |
| `INTEL_HTTP_PORT` | int | `8081` | no | HTTP port. |
| `INTEL_GRPC_PORT` | int | `50051` | no | gRPC `IntelligenceService` port. |
| `INTEL_GRPC_WORKERS` | int | `8` | no | gRPC worker threadpool size. |
| `INTEL_GATEWAY_URL` | string (URL) | `http://gateway-go:8080` | no | Base URL for callbacks to the gateway. |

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
