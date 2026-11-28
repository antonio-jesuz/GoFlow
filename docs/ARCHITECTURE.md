# GoFlow architecture

## Components

| Component | Binary | Responsibility |
|---|---|---|
| API | `cmd/api` | Validates requests, persists jobs, publishes to RabbitMQ, serves reads (cache-first), exposes `/metrics` |
| Worker | `cmd/worker` | Consumes jobs, claims them atomically, runs handlers, records outcomes, publishes retries / dead letters |
| PostgreSQL | - | Source of truth for job state |
| Redis | - | Read-through cache and idempotency keys |
| RabbitMQ | - | Durable delivery of job ids |
| Prometheus / Grafana | - | Metrics, dashboards, alerts |

Both binaries run migrations on start. They are idempotent and serialised with a PostgreSQL advisory lock, so any number of replicas can boot simultaneously.

## Job state machine

```mermaid
stateDiagram-v2
    [*] --> pending: POST /jobs
    pending --> running: worker claims (attempts + 1)
    running --> succeeded: handler returned nil
    running --> pending: handler failed, attempts < max_attempts (retry queue)
    running --> failed: handler failed, attempts >= max_attempts (dead-letter queue)
    running --> running: stale reclaim (worker crashed)
    succeeded --> [*]
    failed --> [*]
```

## Sequence: create and process

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant R as Redis
    participant P as PostgreSQL
    participant Q as RabbitMQ
    participant W as Worker

    C->>A: POST /api/v1/jobs (Idempotency-Key?)
    A->>R: SET NX idem:key
    A->>P: INSERT job (pending)
    A->>Q: publish job_id (confirmed)
    A-->>C: 202 Accepted {id}
    Q->>W: deliver job_id
    W->>P: UPDATE ... SET running WHERE pending (atomic claim)
    W->>W: run handler (timeout, panic recovery)
    alt success
        W->>P: status = succeeded, result
    else failure, attempts left
        W->>P: status = pending, error
        W->>Q: publish to retry exchange (TTL 10s)
    else failure, no attempts left
        W->>P: status = failed, error
        W->>Q: publish to dead exchange
    end
    W->>R: DEL job:id
    W->>Q: ack
    C->>A: GET /api/v1/jobs/{id}
    A->>R: GET job:id (miss -> read PostgreSQL, SET with TTL)
    A-->>C: 200 {status, result}
```

## RabbitMQ topology

```mermaid
flowchart LR
    subgraph exchanges
      EJ[goflow.jobs]
      ER[goflow.jobs.retry]
      ED[goflow.jobs.dead]
    end
    EJ --> QJ[(goflow.jobs)]
    ER --> QR[("goflow.jobs.retry<br/>TTL 10s")]
    ED --> QD[(goflow.jobs.dead)]
    QR -- "dead-letter on TTL" --> EJ
    QJ --> W[Workers]
```

- All exchanges and queues are **durable**, messages are **persistent**, the publisher uses **confirms**, consumers use **manual acks** with prefetch equal to concurrency.
- The retry queue has no consumer: its TTL expires and RabbitMQ dead-letters the message back to the work exchange. This gives a delayed retry without any scheduler.
- The dead queue keeps terminally failed job ids for inspection in the management UI.
- Messages contain **only the job id**; PostgreSQL stays the single source of truth.

## Delivery guarantees

| Scenario | Behaviour |
|---|---|
| Worker crashes mid-job | Message is redelivered. The job is `running`, so workers get `ErrBusy` and requeue the message until the job becomes stale (`JOB_TIMEOUT + 30s`), then it is reclaimed and re-run |
| Duplicate delivery of a finished job | Claim fails with `ErrNotClaimable`; message is acked and dropped |
| Handler panics | Recovered and handled as a failed attempt |
| Handler exceeds `JOB_TIMEOUT` | Its context is cancelled; treated as a failed attempt |
| Infrastructure error while recording an outcome | `Process` returns an error, the message is requeued after a short backoff |
| Redis unavailable | Reads go to PostgreSQL; idempotency is skipped (logged) |
| Broker unavailable on create | Job is marked `failed`, request returns `500` |
| Worker receives SIGTERM | Stops consuming, finishes in-flight jobs, then exits |

Net effect: **at-least-once execution**, which is why handlers must be idempotent.

## Cache strategy

- **Read-through** on `GET /jobs/{id}` with key `job:<id>` and a short TTL (default 10 s).
- **Invalidation** by the worker on every state transition (`running`, final outcome).
- The TTL bounds staleness in the rare race where an API node re-populates the cache between a transition and its invalidation.
- **Idempotency keys** use `SET NX` with a 24 h TTL under `idem:<key>`.

## Design decisions (ADR summary)

1. **RabbitMQ for the queue, PostgreSQL for state.** Brokers are bad databases and databases are bad brokers. Keeping job data out of messages makes redelivery and replay safe.
2. **Claim with a conditional `UPDATE`.** One round trip, no distributed lock, correct under any number of workers.
3. **Retry via TTL queue + dead-lettering.** Native RabbitMQ feature; no plugin or scheduler required. Trade-off: fixed delay.
4. **Interfaces owned by the consumer (`service`).** Adapters implement them; tests substitute mocks. Domain and service never import pgx, go-redis or amqp.
5. **Route-pattern metric labels.** Using Chi's matched pattern (`/api/v1/jobs/{id}`) rather than the raw path keeps Prometheus cardinality bounded.
6. **Embedded migrations.** SQL files ship inside the binary; no extra migration tool or init container.

## Known gaps

See the "Design decisions and known limitations" and "Roadmap" sections of the README, most importantly the **transactional outbox** that would close the DB-write/publish gap.
