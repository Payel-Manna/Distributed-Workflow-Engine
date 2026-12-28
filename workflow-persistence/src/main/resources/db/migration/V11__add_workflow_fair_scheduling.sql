ALTER TABLE workflow_executions
    ADD COLUMN last_scheduled_at TIMESTAMPTZ;

CREATE INDEX idx_workflow_executions_fair_scheduling
    ON workflow_executions (
        last_scheduled_at ASC NULLS FIRST,
        created_at ASC,
        id ASC
    )
    WHERE status IN ('CREATED', 'RUNNING');