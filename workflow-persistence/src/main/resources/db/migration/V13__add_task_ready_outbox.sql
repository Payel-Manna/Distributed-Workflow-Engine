-- Transactional outbox for "a task became READY" notifications.
-- A trigger writes the row, so every code path that makes a task READY
-- (submission, dependency activation, retry, crash recovery) is covered,
-- atomically with the state change itself.
CREATE TABLE task_outbox (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_execution_id   UUID NOT NULL
        REFERENCES task_executions (id) ON DELETE CASCADE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    available_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at        TIMESTAMPTZ
);

CREATE INDEX idx_task_outbox_unpublished
    ON task_outbox (available_at, created_at)
    WHERE published_at IS NULL;

CREATE INDEX idx_task_outbox_task
    ON task_outbox (task_execution_id);

CREATE FUNCTION enqueue_task_ready() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO task_outbox (task_execution_id, available_at)
    VALUES (NEW.id, COALESCE(NEW.next_retry_at, now()));
    RETURN NULL;
END;
$$;

CREATE TRIGGER trg_task_ready_insert
    AFTER INSERT ON task_executions
    FOR EACH ROW
    WHEN (NEW.status = 'READY')
    EXECUTE FUNCTION enqueue_task_ready();

CREATE TRIGGER trg_task_ready_update
    AFTER UPDATE OF status ON task_executions
    FOR EACH ROW
    WHEN (NEW.status = 'READY' AND OLD.status IS DISTINCT FROM 'READY')
    EXECUTE FUNCTION enqueue_task_ready();

-- Tasks already READY while a workflow was paused need a fresh wake-up.
CREATE FUNCTION enqueue_resumed_tasks() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO task_outbox (task_execution_id, available_at)
    SELECT id, COALESCE(next_retry_at, now())
    FROM task_executions
    WHERE workflow_execution_id = NEW.id AND status = 'READY';
    RETURN NULL;
END;
$$;

CREATE TRIGGER trg_workflow_resumed
    AFTER UPDATE OF status ON workflow_executions
    FOR EACH ROW
    WHEN (OLD.status IN ('PAUSED', 'PAUSING') AND NEW.status = 'RUNNING')
    EXECUTE FUNCTION enqueue_resumed_tasks();
