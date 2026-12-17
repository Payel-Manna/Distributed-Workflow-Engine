
ALTER TABLE workflow_executions
    ADD COLUMN idempotency_key VARCHAR(255),
    ADD COLUMN request_hash VARCHAR(64);

-- A NULL key is allowed, so existing clients retain normal behavior.
-- PostgreSQL permits multiple NULL values in a UNIQUE constraint.
ALTER TABLE workflow_executions
    ADD CONSTRAINT uq_workflow_executions_idempotency_key
    UNIQUE (idempotency_key);

ALTER TABLE workflow_executions
    ADD CONSTRAINT chk_workflow_idempotency_pair
    CHECK (
        (idempotency_key IS NULL AND request_hash IS NULL)
        OR
        (idempotency_key IS NOT NULL AND request_hash IS NOT NULL)
    );
