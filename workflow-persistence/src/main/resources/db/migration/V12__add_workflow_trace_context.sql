ALTER TABLE workflow_executions
    ADD COLUMN traceparent VARCHAR(128);

ALTER TABLE workflow_executions
    ADD COLUMN tracestate VARCHAR(512);