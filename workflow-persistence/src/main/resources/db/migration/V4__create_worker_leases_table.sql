
CREATE TABLE worker_leases (
    id UUID PRIMARY KEY,

    task_execution_id UUID NOT NULL
        REFERENCES task_executions(id)
        ON DELETE CASCADE,

    worker_id UUID NOT NULL
        REFERENCES workers(id)
        ON DELETE RESTRICT,

    lease_token UUID NOT NULL UNIQUE,

    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',

    acquired_at TIMESTAMPTZ NOT NULL,
    last_renewed_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT worker_leases_status_check
        CHECK (status IN ('ACTIVE', 'EXPIRED', 'RELEASED')),

    CONSTRAINT worker_leases_timestamps_check
        CHECK (
            last_renewed_at >= acquired_at
            AND expires_at > last_renewed_at
        ),

    CONSTRAINT worker_leases_version_check
        CHECK (version >= 0)
);

-- Only one active lease may own a task at any moment.
CREATE UNIQUE INDEX idx_worker_leases_one_active_per_task
    ON worker_leases(task_execution_id)
    WHERE status = 'ACTIVE';

-- Find active leases belonging to a worker.
CREATE INDEX idx_worker_leases_active_worker
    ON worker_leases(worker_id, expires_at)
    WHERE status = 'ACTIVE';

-- Find expired active leases for recovery.
CREATE INDEX idx_worker_leases_expiration
    ON worker_leases(expires_at)
    WHERE status = 'ACTIVE';
