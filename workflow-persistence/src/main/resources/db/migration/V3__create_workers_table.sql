
CREATE TABLE workers (
    id UUID PRIMARY KEY,

    worker_name VARCHAR(255) NOT NULL,
    hostname VARCHAR(255) NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',

    registered_at TIMESTAMPTZ NOT NULL,
    last_heartbeat_at TIMESTAMPTZ NOT NULL,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT workers_name_not_empty_check
        CHECK (length(trim(worker_name)) > 0),

    CONSTRAINT workers_hostname_not_empty_check
        CHECK (length(trim(hostname)) > 0),

    CONSTRAINT workers_status_check
        CHECK (status IN ('ACTIVE', 'STOPPED')),

    CONSTRAINT workers_heartbeat_check
        CHECK (last_heartbeat_at >= registered_at),

    CONSTRAINT workers_version_check
        CHECK (version >= 0)
);

-- Efficiently find active workers whose heartbeat needs checking.
CREATE INDEX idx_workers_active_heartbeat
    ON workers (last_heartbeat_at)
    WHERE status = 'ACTIVE';

-- Useful when inspecting workers by machine.
CREATE INDEX idx_workers_hostname
    ON workers (hostname);
