# Workflow Persistence

PostgreSQL is the durable source of truth for workflow execution state.

## Schema

### workflow_executions

One row per workflow run.

Stores:
- Workflow identifier
- Workflow definition snapshot
- Workflow lifecycle status
- Execution timestamps
- Maximum observed concurrency
- Optimistic locking version

### task_executions

One row per task in a workflow run.

Stores:
- Task identifier and status
- Execution timestamps and duration
- Serialized task output
- Failure information
- Optimistic locking version

### task_dependencies

Stores the DAG dependency relationships for a particular
workflow execution.

Both sides of every dependency reference task executions
belonging to the same workflow run.

### task_attempts

One row per actual task-handler invocation.

This supports retries and historical inspection without
overwriting previous attempts.

## Design decisions

1. PostgreSQL is the source of truth.
2. JSONB stores workflow-definition snapshots and task outputs.
3. Every workflow run receives its own UUID.
4. Task IDs are unique within one workflow run, not globally.
5. Dependency relationships are stored per workflow run.
6. Task attempts are separate from task executions.
7. Version columns prepare the schema for optimistic concurrency
   control.
8. Foreign keys preserve referential integrity.
9. Timestamps use TIMESTAMPTZ to represent absolute instants.

## Execution guarantees

The schema does not by itself guarantee exactly-once execution.

The intended model is at-least-once task execution with
idempotency and durable state transitions. External side effects
must be designed to tolerate retries.