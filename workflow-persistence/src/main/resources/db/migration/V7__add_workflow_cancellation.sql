
-- Add workflow cancellation states.

ALTER TABLE workflow_executions
    DROP CONSTRAINT workflow_executions_status_check;

ALTER TABLE workflow_executions
    ADD CONSTRAINT workflow_executions_status_check
    CHECK (status IN (
        'CREATED',
        'RUNNING',
        'CANCELLING',
        'COMPLETED',
        'FAILED',
        'CANCELLED'
    ));

-- A workflow cancelled before starting may have completed_at
-- while started_at remains NULL.
ALTER TABLE workflow_executions
    DROP CONSTRAINT workflow_executions_check;

ALTER TABLE workflow_executions
    ADD CONSTRAINT workflow_executions_timestamps_check
    CHECK (
        completed_at IS NULL
        OR started_at IS NOT NULL
        OR status = 'CANCELLED'
    );

-- Add CANCELLED to task states.
ALTER TABLE task_executions
    DROP CONSTRAINT task_executions_status_check;

ALTER TABLE task_executions
    ADD CONSTRAINT task_executions_status_check
    CHECK (status IN (
        'PENDING',
        'READY',
        'RUNNING',
        'COMPLETED',
        'FAILED',
        'BLOCKED',
        'CANCELLED'
    ));

-- BLOCKED and CANCELLED tasks can finish without ever starting.
ALTER TABLE task_executions
    DROP CONSTRAINT task_executions_check;

ALTER TABLE task_executions
    ADD CONSTRAINT task_executions_timestamps_check
    CHECK (
        completed_at IS NULL
        OR started_at IS NOT NULL
        OR status IN ('BLOCKED', 'CANCELLED')
    );

-- Record cancelled attempts separately from failures.
ALTER TABLE task_attempts
    DROP CONSTRAINT task_attempts_status_check;

ALTER TABLE task_attempts
    ADD CONSTRAINT task_attempts_status_check
    CHECK (status IN (
        'RUNNING',
        'COMPLETED',
        'FAILED',
        'CANCELLED'
    ));
