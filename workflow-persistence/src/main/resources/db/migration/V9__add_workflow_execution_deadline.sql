-- Optional absolute deadline for each workflow execution.
ALTER TABLE workflow_executions
    ADD COLUMN deadline_at TIMESTAMPTZ;

-- Efficiently locate workflows whose deadlines have elapsed.
CREATE INDEX idx_workflow_executions_active_deadline
    ON workflow_executions (deadline_at)
    WHERE deadline_at IS NOT NULL
      AND status IN ('CREATED', 'RUNNING');
