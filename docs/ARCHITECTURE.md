# Architecture

## Modules

```mermaid
flowchart BT
  persistence[workflow-persistence] --> core[workflow-core]
  persistence --> worker[workflow-worker]
  persistence --> observability[workflow-observability]
  persistence --> messaging[workflow-messaging]
  recovery[workflow-recovery] --> persistence
  api[workflow-api] --> core
  api --> persistence
  api --> recovery
```

The API process serves REST, relays the outbox, enforces deadlines and recovers
expired leases. Worker processes claim and execute tasks. The worker's `main`
class lives in `workflow-persistence`.

## Database

```mermaid
erDiagram
  workflow_executions ||--o{ task_executions : contains
  workflow_executions ||--o{ task_dependencies : defines
  task_executions ||--o{ task_attempts : records
  task_executions ||--o{ worker_leases : "owned through"
  workers ||--o{ worker_leases : holds
  task_executions ||--o{ task_outbox : announces
```

| Table | Holds |
|---|---|
| `workflow_executions` | Status, definition, deadline, idempotency key and request hash, last scheduled time, trace context |
| `task_executions` | Status, priority, retry time, output, version |
| `task_dependencies` | Edges of the DAG |
| `task_attempts` | One row per attempt, with worker, duration and error |
| `workers` | Registration and last heartbeat |
| `worker_leases` | Lease token and expiry. A unique index allows one `ACTIVE` lease per task |
| `task_outbox` | Wake-up events waiting to be published |

## Scheduling

1. Choose the `CREATED` or `RUNNING` workflow that was scheduled longest ago
   (never-scheduled first), among those with an eligible task.
2. Within it, lock the eligible task ordered by `priority DESC, created_at, id`
   using `FOR UPDATE SKIP LOCKED`.
3. In the same transaction, mark it `RUNNING`, create the lease and attempt, and
   update the workflow's scheduling time.

Fairness is between workflows; priority applies within the chosen workflow, so a
high-priority task does not jump ahead of another workflow's turn. A worker
reserves a free slot before claiming, so claimed tasks never queue in memory.

## Leases and recovery

A worker renews its lease while the task runs. If it dies, the lease expires
(30 s by default) and the API's recovery monitor, running every 5 s, locks
workflow, task and lease in that order, re-checks the expiry, then retries,
fails or cancels the task. The re-check makes concurrent recoveries safe.

## Messaging

```mermaid
sequenceDiagram
  participant A as API
  participant P as PostgreSQL
  participant Q as RabbitMQ
  participant W as Worker
  A->>P: save workflow (trigger writes outbox row)
  A->>P: lock unpublished rows
  A->>Q: publish
  Q-->>A: confirm
  A->>P: mark published, commit
  Q->>W: wake-up
  W->>Q: ack
  W->>P: claim task with lease
```

| Failure | What happens | Test (`TaskOutboxIntegrationTest`) |
|---|---|---|
| Broker rejects or is unreachable | Rows stay unpublished and are retried | `shouldKeepEventWhenBrokerRejectsIt`, `messagingShouldResumeAfterBrokerOutage` |
| Crash after confirm, before commit | Event is published again | covered by duplicate delivery |
| Duplicate delivery | Extra claim finds nothing | `duplicateMessagesShouldExecuteTaskOnlyOnce` |
| Consumer dies before ack | Broker redelivers | `messageShouldBeRedeliveredWhenConsumerDiesBeforeAck` |
| Consumer dies after ack | Another poll finds the task | polling tests |
| Malformed message | Dead-lettered | `malformedMessageShouldBeDeadLettered` |
| Two relays at once | `SKIP LOCKED` separates them | `shouldNotPublishRowLockedByAnotherRelay` |

The outage test cuts the network connection. It does not restart the broker, so
it does not by itself show that queued messages survive a restart; the queue is
durable and messages persistent for that purpose.

## Observability

The API stores the W3C trace context with the workflow. Worker execution spans
and crash recovery spans are children of it, so one trace follows a workflow
across processes. Logs are JSON with workflow, task, worker and trace IDs.
`GET /health/broker` on the API reports `UP`, `DOWN` or `DISABLED`; it is kept
apart from `/health` because the system works, more slowly, without a broker.
