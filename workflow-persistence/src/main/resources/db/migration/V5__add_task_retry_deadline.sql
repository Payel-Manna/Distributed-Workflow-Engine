
-- Store the earliest time at which a READY task may be retried.
-- NULL means the task has no scheduled retry delay.

ALTER TABLE task_executions
ADD COLUMN next_retry_at TIMESTAMPTZ;

-- Helps schedulers find READY tasks whose retry deadlines have arrived.
CREATE INDEX idx_task_executions_ready_retry
ON task_executions(next_retry_at)
WHERE status = 'READY'
  AND next_retry_at IS NOT NULL;
