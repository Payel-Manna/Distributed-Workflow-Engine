
-- =========================================================
-- Distributed Workflow Orchestration Engine
-- V1: Create workflow execution persistence schema
-- Database: PostgreSQL
-- =========================================================


-- =========================================================
-- 1. Workflow executions
-- One row represents one execution of a workflow definition.
-- =========================================================

CREATE TABLE workflow_executions (
    id UUID PRIMARY KEY,

    workflow_id VARCHAR(255) NOT NULL,

    status VARCHAR(20) NOT NULL
        CHECK (status IN (
            'CREATED',
            'RUNNING',
            'COMPLETED',
            'FAILED'
        )),

    definition_json JSONB NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,

    max_observed_concurrency INTEGER NOT NULL DEFAULT 0
        CHECK (max_observed_concurrency >= 0),

    version BIGINT NOT NULL DEFAULT 0
        CHECK (version >= 0),

    CHECK (
        completed_at IS NULL
        OR started_at IS NOT NULL
    )
);

-- Query workflow executions by workflow ID.
CREATE INDEX idx_workflow_executions_workflow_id
    ON workflow_executions(workflow_id);

-- Query workflow executions by status.
CREATE INDEX idx_workflow_executions_status
    ON workflow_executions(status);

-- Retrieve recent workflow executions efficiently.
CREATE INDEX idx_workflow_executions_created_at
    ON workflow_executions(created_at DESC);


-- =========================================================
-- 2. Task executions
-- One row represents one task within one workflow run.
-- =========================================================

CREATE TABLE task_executions (
    id UUID PRIMARY KEY,

    workflow_execution_id UUID NOT NULL
        REFERENCES workflow_executions(id)
        ON DELETE CASCADE,

    task_id VARCHAR(255) NOT NULL,

    status VARCHAR(20) NOT NULL
        CHECK (status IN (
            'PENDING',
            'READY',
            'RUNNING',
            'COMPLETED',
            'FAILED',
            'BLOCKED'
        )),

    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,

    duration_ms BIGINT
        CHECK (duration_ms IS NULL OR duration_ms >= 0),

    output_json JSONB NOT NULL DEFAULT '{}'::jsonb,

    failure_message TEXT,

    version BIGINT NOT NULL DEFAULT 0
        CHECK (version >= 0),

    -- Required as the target of composite foreign keys
    -- in the task_dependencies table.
    UNIQUE (workflow_execution_id, task_id),

    CHECK (
        completed_at IS NULL
        OR started_at IS NOT NULL
    )
);

-- Retrieve all tasks belonging to a workflow execution.
CREATE INDEX idx_task_executions_workflow
    ON task_executions(workflow_execution_id);

-- Query tasks by execution status.
CREATE INDEX idx_task_executions_status
    ON task_executions(status);


-- =========================================================
-- 3. Task dependencies
-- Stores the dependency graph for a particular workflow run.
-- =========================================================

CREATE TABLE task_dependencies (
    workflow_execution_id UUID NOT NULL,

    task_id VARCHAR(255) NOT NULL,

    depends_on_task_id VARCHAR(255) NOT NULL,

    PRIMARY KEY (
        workflow_execution_id,
        task_id,
        depends_on_task_id
    ),

    -- A task cannot depend on itself.
    CHECK (task_id <> depends_on_task_id),

    -- The dependent task must belong to this workflow execution.
    FOREIGN KEY (workflow_execution_id, task_id)
        REFERENCES task_executions(
            workflow_execution_id,
            task_id
        )
        ON DELETE CASCADE,

    -- The prerequisite task must belong to this workflow execution.
    FOREIGN KEY (workflow_execution_id, depends_on_task_id)
        REFERENCES task_executions(
            workflow_execution_id,
            task_id
        )
        ON DELETE CASCADE
);

-- Find tasks that depend on a particular prerequisite.
CREATE INDEX idx_task_dependencies_parent
    ON task_dependencies(
        workflow_execution_id,
        depends_on_task_id
    );


-- =========================================================
-- 4. Task attempts
-- Every actual handler invocation gets its own attempt row.
-- Supports retry history and execution diagnostics.
-- =========================================================

CREATE TABLE task_attempts (
    id UUID PRIMARY KEY,

    task_execution_id UUID NOT NULL
        REFERENCES task_executions(id)
        ON DELETE CASCADE,

    attempt_number INTEGER NOT NULL
        CHECK (attempt_number > 0),

    status VARCHAR(20) NOT NULL
        CHECK (status IN (
            'RUNNING',
            'COMPLETED',
            'FAILED'
        )),

    worker_id VARCHAR(255),

    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,

    duration_ms BIGINT
        CHECK (duration_ms IS NULL OR duration_ms >= 0),

    error_message TEXT,

    -- Each attempt number must be unique for a task.
    UNIQUE (task_execution_id, attempt_number),

    CHECK (
        completed_at IS NULL
        OR completed_at >= started_at
    )
);

-- Retrieve attempt history for a task.
CREATE INDEX idx_task_attempts_task_execution
    ON task_attempts(task_execution_id);

-- Query attempts by status.
CREATE INDEX idx_task_attempts_status
    ON task_attempts(status);


-- =========================================================
-- End of V1 migration
-- =========================================================
