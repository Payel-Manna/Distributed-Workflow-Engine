# Distributed Workflow Orchestration Engine

Runs DAGs of dependent tasks across independent Java 21 workers. PostgreSQL is
the source of truth; RabbitMQ only tells workers that work may be waiting.

## Architecture

```mermaid
flowchart LR
  C[Client] -->|REST| A[workflow-api]
  A -->|state, one transaction| P[(PostgreSQL)]
  P -->|outbox rows| R[Outbox relay, in API]
  R -->|wake-up| Q[[RabbitMQ]]
  Q --> W[Workers x N]
  W -->|claim, lease, result| P
  A -->|crash recovery, deadlines| P
  A & W -->|OTLP| O[Collector] --> J[Jaeger]
```

Module dependencies: `core`, `worker`, `observability`, `messaging` are leaves;
`persistence` uses all four; `recovery` uses `persistence`; `api` uses
`core`, `persistence` and `recovery`.

## States

```mermaid
stateDiagram-v2
  [*] --> PENDING
  [*] --> READY
  PENDING --> READY: dependencies completed
  PENDING --> BLOCKED: dependency failed
  READY --> RUNNING: claimed with lease
  RUNNING --> COMPLETED
  RUNNING --> READY: retry
  RUNNING --> FAILED: attempts exhausted
  RUNNING --> CANCELLED
```

Workflows move `CREATED -> RUNNING -> COMPLETED | FAILED`, with
`CANCELLING -> CANCELLED` and `PAUSING -> PAUSED -> RUNNING`.

Main tables: `workflow_executions`, `task_executions`, `task_dependencies`,
`task_attempts`, `workers`, `worker_leases`, `task_outbox`.

## Design decisions

- **Claiming.** The least recently scheduled workflow is chosen, then its
  highest-priority task (`priority DESC, created_at, id`) is locked with
  `FOR UPDATE SKIP LOCKED`. Task, lease and attempt commit together.
- **Recovery.** Workers renew leases while a task runs. The API process checks
  every 5 s for expired leases and retries or fails the task. Lock order is
  workflow, task, lease.
- **Outbox.** A database trigger writes `task_outbox` in the same transaction
  that makes a task `READY`, so no code path can forget it. Cost: some logic
  lives in SQL.
- **Delivery.** At-least-once. A message never assigns a task, so duplicates and
  stale messages are harmless. Malformed messages go to
  `workflow.task-ready.dead`. Task retries stay in PostgreSQL.
- **Fallback.** Workers keep polling, so a broker outage adds latency only.
- **Execution guarantee.** A task can run again after a crash or lost lease, so
  handlers with external side effects must be idempotent.

## Run with Docker

```bash
docker compose --profile app up --build -d
```

API `:8080`, Jaeger `:16686`, RabbitMQ `:15672`, Prometheus `:9090`,
Grafana `:3000`. Credentials in the compose file are for local use only.

```bash
curl -i -X POST http://localhost:8080/api/workflows \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -d '{"workflowId":"demo","tasks":[
        {"id":"task-a","dependencies":[]},
        {"id":"task-b","dependencies":["task-a"]}]}'
```

Demo handlers exist for `demo-greeting`, `task-a` and `task-b`.

## API

| Method and path | Purpose |
|---|---|
| `POST /api/workflows` | Submit. Headers: `Idempotency-Key`, `Workflow-Timeout-Millis`, `traceparent`. Returns 202 |
| `GET /api/workflows/{id}` | Workflow status |
| `GET /api/workflows/{id}/tasks` | Task states |
| `POST /api/workflows/{id}/cancel`, `/pause`, `/resume` | Lifecycle |
| `GET /health` | Health |

## Tests

Tests use a separate database. Create it once:

```bash
docker exec workflow-postgres psql -U workflow_user -d postgres \
  -c 'CREATE DATABASE workflow_engine_test'
mvn clean install
```

The broker round-trip test is skipped when RabbitMQ is not reachable.

## Benchmark

Measured on a 2-core, 7 GB Linux sandbox with PostgreSQL 16 on the same
machine; 1,000 tasks of 10 ms in 100 workflows; workers as threads in one JVM;
polling only (no RabbitMQ). One run each, so treat as indicative.

| Workers x concurrency | Tasks/s | Queue wait p50 | p95 |
|---|---|---|---|
| 1 x 1 | 44 | 13.3 s | 21.8 s |
| 1 x 4 | 90 | 6.3 s | 10.8 s |
| 4 x 2 | 166 | 3.2 s | 5.8 s |

Queue wait is dominated by backlog, since all tasks are submitted up front.
Rerun on your hardware with `ThroughputBenchmark`
(`workflow-persistence/src/test/java/.../benchmark`) against an idle database.

## Known limitations

- A database error while polling or saving a result stops the worker; it relies
  on a process or container restart.
- A claim can come back empty if every ready task of the selected workflow is
  locked by other claimers, even when other workflows have work.
- A message wakes one worker; if it is full, others find the task by polling.
- With no broker configured, unpublished outbox rows accumulate.
- Crash recovery runs in the API process, so it pauses while the API is down.
- No recovery spans, no worker liveness monitor, no authentication.
