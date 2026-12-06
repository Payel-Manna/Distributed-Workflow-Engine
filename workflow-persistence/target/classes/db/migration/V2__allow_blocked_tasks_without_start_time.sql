
-- A blocked task never starts execution.
-- Therefore, completed_at may be populated while started_at remains NULL.

ALTER TABLE task_executions
DROP CONSTRAINT task_executions_check;

ALTER TABLE task_executions
ADD CONSTRAINT task_executions_check
CHECK (
    completed_at IS NULL
    OR started_at IS NOT NULL
    OR status = 'BLOCKED'
);
