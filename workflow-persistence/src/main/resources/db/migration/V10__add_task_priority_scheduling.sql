ALTER TABLE task_executions
    ADD COLUMN priority INTEGER NOT NULL DEFAULT 0;

ALTER TABLE task_executions
    ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP;

CREATE INDEX idx_task_executions_ready_priority
    ON task_executions (
        priority DESC,
        created_at ASC,
        id ASC
    )
    WHERE status = 'READY';