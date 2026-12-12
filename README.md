<h1 align="center">GoFlow</h1>

<p align="center">
  A production-style <b>asynchronous job processing platform</b> written in Go.<br>
  REST API · durable queue · retries with dead-letter · caching · full observability.
</p>

<p align="center">
  <a href="https://github.com/antonio-jesuz/goflow/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/antonio-jesuz/goflow/actions/workflows/ci.yml/badge.svg"></a>
  <img alt="Go" src="https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white">
  <img alt="License" src="https://img.shields.io/badge/license-MIT-green">
</p>

---

## What is GoFlow?

GoFlow lets clients submit **jobs** over HTTP and have them executed **asynchronously** by a pool of horizontally scalable workers. A job is stored in PostgreSQL, travels through RabbitMQ, is executed by a registered handler, and its status/result can be polled through the API.

It is designed as a reference implementation of patterns you meet in real backend systems:

| Concern | How GoFlow handles it |
|---|---|
| **Reliability** | Durable queues, publisher confirms, manual acks, at-least-once delivery |
| **Failure handling** | Per-job `max_attempts`, delayed retry queue, dead-letter queue, panic recovery, per-job timeout |
| **Concurrency safety** | Atomic claim of a job with a single SQL `UPDATE` (no double execution); stale-job reclaim if a worker crashes |
| **Idempotency** | `Idempotency-Key` header backed by Redis `SET NX` |
| **Performance** | Read-through Redis cache for `GET /jobs/{id}` with invalidation on every state change |
| **Observability** | Prometheus metrics, ready-made Grafana dashboard, alert rules, structured JSON logs, request IDs |
| **Operability** | Health & readiness probes, graceful shutdown, 12-factor config, auto-applied migrations |
| **Delivery** | Multi-stage Docker image, Compose stack, GitHub Actions CI/CD, Dependabot |

## Architecture

```mermaid
flowchart LR
    C([Client]) -- REST --> API["GoFlow API<br/>(Chi)"]
    API -- persist --> PG[(PostgreSQL)]
    API -- cache / idempotency --> R[(Redis)]
    API -- publish --> MQ{{RabbitMQ}}
    MQ -- consume --> W["GoFlow Worker<br/>(N replicas)"]
    W -- state transitions --> PG
    W -- invalidate cache --> R
    W -. retry / dead-letter .-> MQ
    P[Prometheus] -- scrape --> API
    P -- scrape --> W
    G[Grafana] --> P
```

Life of a job:

1. `POST /api/v1/jobs` validates the request, stores the job as `pending` and publishes its id to RabbitMQ → **202 Accepted**.
2. A worker receives the message and **atomically claims** the job (`pending → running`).
3. The registered handler runs with a timeout.
4. On success the job becomes `succeeded` with its `result`. On failure it goes to the **retry queue** (10 s delay) until `max_attempts` is reached, then to the **dead-letter queue** and becomes `failed`.
5. `GET /api/v1/jobs/{id}` returns the current state (served from Redis when possible).

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for sequence diagrams, the RabbitMQ topology, the state machine and the design trade-offs.

## Tech stack

| Technology | Role |
|---|---|
| **Go 1.24** | Language (`log/slog`, `context`, graceful shutdown) |
| **Chi** | HTTP router and middleware |
| **PostgreSQL 16** (pgx) | Source of truth for jobs |
| **Redis 7** | Read cache and idempotency keys |
| **RabbitMQ 3.13** | Work queue, retry queue, dead-letter queue |
| **Docker / Compose** | Packaging and local environment |
| **Prometheus + Grafana** | Metrics, dashboards, alerts |
| **GitHub Actions** | Lint, test (race detector), security scans, image SBOMs and releases |
| **Testify** | Assertions and mocks |

## Quick start

Requirements: Docker with Compose v2 and Go 1.24+ (only to generate `go.sum`).

```bash
git clone https://github.com/antonio-jesuz/goflow.git
cd goflow

go mod tidy        # generates go.sum - commit it afterwards
make up            # builds and starts the whole stack
```

| Service | URL | Credentials |
|---|---|---|
| API | http://localhost:8080 | - |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | - |
| RabbitMQ UI | http://localhost:15672 | goflow / goflow |

### Try it

```bash
# 1) Create a job (built-in "echo" handler)
curl -s -X POST localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"echo","payload":{"hello":"goflow"}}'

# 2) Poll its status (replace <id>)
curl -s localhost:8080/api/v1/jobs/<id>

# 3) Idempotent creation: repeating the call returns the SAME job (200 instead of 202)
curl -s -X POST localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: order-42' \
  -d '{"type":"sleep","payload":{"seconds":2}}'

# 4) Watch retries and the dead-letter queue (fails 3 times, ~20 s)
curl -s -X POST localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"fail","payload":{"message":"boom"},"max_attempts":3}'

# 5) List failed jobs
curl -s 'localhost:8080/api/v1/jobs?status=failed&limit=10'

# 6) Scale workers and open the Grafana dashboard
make scale N=5
```

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/v1/jobs` | Create a job. `202` new, `200` idempotent replay |
| `GET` | `/api/v1/jobs/{id}` | Get a job |
| `GET` | `/api/v1/jobs?status=&limit=&offset=` | List jobs (newest first) |
| `GET` | `/healthz` | Liveness |
| `GET` | `/readyz` | Readiness (PostgreSQL, Redis, RabbitMQ) |
| `GET` | `/metrics` | Prometheus metrics |

Create request body:

```json
{ "type": "echo", "payload": { "any": "json" }, "max_attempts": 3 }
```

Errors are always `{"error": "message"}` with `400` (bad request), `404`, `409` (idempotency key in flight), `422` (unknown type / invalid input) or `500`.
The full contract is in [docs/openapi.yaml](docs/openapi.yaml).

### Built-in job types

| Type | Payload | Behaviour |
|---|---|---|
| `echo` | any JSON | Returns the payload as the result |
| `sleep` | `{"seconds": 0-30}` | Waits, honouring timeout/cancellation |
| `fail` | `{"message": "..."}` | Always fails - demonstrates retries and dead-lettering |

### Adding your own job type

```go
// internal/jobs/registry.go (or any wiring code)
reg.Register("send_email", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
    var p struct{ To, Subject string }
    if err := json.Unmarshal(payload, &p); err != nil {
        return nil, err
    }
    // ... do the work; must be idempotent (delivery is at-least-once)
    return json.RawMessage(`{"sent":true}`), nil
})
```

## Configuration

All settings are environment variables (see [.env.example](.env.example)).

| Variable | Default | Description |
|---|---|---|
| `HTTP_ADDR` | `:8080` | API listen address |
| `WORKER_METRICS_ADDR` | `:9091` | Worker metrics/health address |
| `DATABASE_URL` | `postgres://goflow:goflow@localhost:5432/goflow?sslmode=disable` | PostgreSQL DSN |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `RABBITMQ_URL` | `amqp://goflow:goflow@localhost:5672/` | AMQP URL |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `WORKER_CONCURRENCY` | `4` | Parallel jobs per worker |
| `JOB_TIMEOUT` | `30s` | Max duration of one job execution |
| `CACHE_TTL` | `10s` | TTL of cached job reads |

## Observability

Metrics (all prefixed `goflow_`):

| Metric | Type | Labels |
|---|---|---|
| `http_requests_total` | counter | `method`, `route`, `status` |
| `http_request_duration_seconds` | histogram | `method`, `route` |
| `jobs_created_total` | counter | `type` |
| `jobs_processed_total` | counter | `type`, `outcome` (`succeeded`/`retried`/`failed`) |
| `job_duration_seconds` | histogram | `type` |
| `jobs_in_flight` | gauge | - |

The provisioned **GoFlow Overview** dashboard shows request rate, p95 latency, job throughput by outcome, job duration and in-flight jobs. Alert rules (permanent-failure rate, API 5xx rate, target down) live in [deployments/prometheus/alerts.yml](deployments/prometheus/alerts.yml).

## Project layout

```
cmd/
  api/                 REST API entrypoint
  worker/              queue consumer entrypoint
internal/
  domain/              Job entity, statuses, sentinel errors (no infra imports)
  service/             business logic + processing state machine (depends on interfaces)
  jobs/                handler registry + built-in handlers
  httpapi/             Chi router, handlers, middleware
  repository/postgres/ pgx repository + embedded-SQL migrator
  cache/rediscache/    Redis implementation of the cache interface
  queue/rabbitmq/      publisher (with confirms) and consumer
  metrics/             Prometheus metric definitions
  config/ logging/     env config and slog setup
migrations/            versioned SQL (embedded into the binary)
deployments/           Prometheus and Grafana provisioning
docs/                  architecture notes and OpenAPI spec
.github/workflows/     CI and release pipelines
```

The dependency rule is simple: `domain` knows nothing; `service` depends on small interfaces; adapters (`postgres`, `rediscache`, `rabbitmq`, `httpapi`) depend inward. That is what makes the business logic unit-testable without any infrastructure.

## Testing

```bash
make test     # go test -race ./...
make cover    # with coverage summary
make lint     # golangci-lint
```

Tests use **Testify** (`assert`, `require`, `mock`). Service logic is tested against mocked repository/queue/cache; HTTP handlers through `httptest`. CI runs lint, vet, tests with the race detector, scans Go dependencies and both Docker images, and builds both images on every push and PR.

## CI/CD

- **`ci.yml`** - lint (golangci-lint), `go vet`, tests with `-race` and coverage artifact, Trivy dependency/configuration and image scans, Docker builds of `api` and `worker`, and CycloneDX SBOM artifacts for both images.
- **`gitleaks.yml`** - checks the full Git history for accidentally committed secrets on pushes, pull requests, and weekly.
- **`codeql.yml`** - analyzes Go code with CodeQL security-extended queries on pushes, pull requests, and weekly.
- **`release.yml`** - on a `vX.Y.Z` tag, builds and pushes `ghcr.io/<owner>/goflow-api` and `goflow-worker`, scans the published images with Trivy, and uploads CycloneDX SBOM artifacts.
- **Dependabot** keeps Go modules, Actions and base images current.

## Design decisions and known limitations

Being explicit about trade-offs is part of the design:

- **At-least-once delivery.** Handlers must be idempotent. A claim guard prevents concurrent double execution, and crashed workers' jobs are reclaimed after `JOB_TIMEOUT + 30s`.
- **Dual write (DB + broker).** `POST /jobs` writes to PostgreSQL and then publishes. If publishing fails the job is marked `failed` so it never hangs, but a crash between the two steps can leave a `pending` job unpublished. The production fix is a **transactional outbox** (see roadmap).
- **Redis is optional at runtime.** Cache and idempotency failures degrade gracefully (logged, request continues); they never fail a request.
- **Redis role.** Redis is used for caching and short-lived coordination (idempotency keys). Durable queueing is deliberately RabbitMQ's job.
- **Fixed retry delay** (10 s). Exponential backoff needs per-delay retry queues or the delayed-message plugin.
- **No authentication** on the API; put it behind a gateway or add middleware before exposing it publicly.

## Roadmap

- [ ] Transactional outbox + relay for exactly-once-enqueue semantics
- [ ] Exponential backoff and configurable retry delay per job
- [ ] Integration tests with Testcontainers (PostgreSQL, Redis, RabbitMQ)
- [ ] OpenTelemetry tracing across API → queue → worker
- [ ] Scheduled / delayed jobs and job cancellation
- [ ] API-key authentication and rate limiting (Redis)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Issues and pull requests are welcome.

## License

[MIT](LICENSE)
