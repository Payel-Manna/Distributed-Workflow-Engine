package com.workflow.worker.model;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record Worker(
        UUID id,
        String workerName,
        String hostname,
        WorkerStatus status,
        Instant registeredAt,
        Instant lastHeartbeatAt,
        long version
) {

    public Worker {
        Objects.requireNonNull(id, "Worker ID cannot be null");
        Objects.requireNonNull(status, "Worker status cannot be null");
        Objects.requireNonNull(registeredAt, "Registration time cannot be null");
        Objects.requireNonNull(lastHeartbeatAt, "Last heartbeat cannot be null");

        if (workerName == null || workerName.isBlank()) {
            throw new IllegalArgumentException("Worker name cannot be empty");
        }

        if (hostname == null || hostname.isBlank()) {
            throw new IllegalArgumentException("Hostname cannot be empty");
        }

        if (lastHeartbeatAt.isBefore(registeredAt)) {
            throw new IllegalArgumentException(
                    "Last heartbeat cannot be before registration"
            );
        }

        if (version < 0) {
            throw new IllegalArgumentException("Version cannot be negative");
        }
    }

    public static Worker register(
            String workerName,
            String hostname,
            Instant registeredAt
    ) {
        Objects.requireNonNull(registeredAt, "Registration time cannot be null");

        return new Worker(
                UUID.randomUUID(),
                workerName,
                hostname,
                WorkerStatus.ACTIVE,
                registeredAt,
                registeredAt,
                0
        );
    }

    public Worker heartbeat(Instant heartbeatAt) {
        Objects.requireNonNull(heartbeatAt, "Heartbeat time cannot be null");

        if (status == WorkerStatus.STOPPED) {
            throw new IllegalStateException(
                    "A stopped worker cannot send heartbeats"
            );
        }

        if (heartbeatAt.isBefore(lastHeartbeatAt)) {
            throw new IllegalArgumentException(
                    "Heartbeat cannot move backwards in time"
            );
        }

        return new Worker(
                id,
                workerName,
                hostname,
                status,
                registeredAt,
                heartbeatAt,
                version + 1
        );
    }

    public Worker stop() {
        if (status == WorkerStatus.STOPPED) {
            return this;
        }

        return new Worker(
                id,
                workerName,
                hostname,
                WorkerStatus.STOPPED,
                registeredAt,
                lastHeartbeatAt,
                version + 1
        );
    }

    public WorkerHealth healthAt(
            Instant now,
            Duration heartbeatTimeout
    ) {
        Objects.requireNonNull(now, "Current time cannot be null");
        Objects.requireNonNull(
                heartbeatTimeout,
                "Heartbeat timeout cannot be null"
        );

        if (heartbeatTimeout.isNegative() || heartbeatTimeout.isZero()) {
            throw new IllegalArgumentException(
                    "Heartbeat timeout must be positive"
            );
        }

        if (status == WorkerStatus.STOPPED) {
            return WorkerHealth.STOPPED;
        }

        if (now.isBefore(lastHeartbeatAt)) {
            return WorkerHealth.UNHEALTHY;
        }

        Duration elapsed = Duration.between(lastHeartbeatAt, now);

        return elapsed.compareTo(heartbeatTimeout) <= 0
                ? WorkerHealth.HEALTHY
                : WorkerHealth.UNHEALTHY;
    }
}