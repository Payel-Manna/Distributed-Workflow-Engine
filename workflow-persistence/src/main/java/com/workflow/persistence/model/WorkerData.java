
package com.workflow.persistence.model;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record WorkerData(
        UUID id,
        String workerName,
        String hostname,
        String status,
        Instant registeredAt,
        Instant lastHeartbeatAt,
        long version
) {

    public WorkerData {
        Objects.requireNonNull(id, "Worker ID cannot be null");
        Objects.requireNonNull(status, "Worker status cannot be null");
        Objects.requireNonNull(registeredAt, "Registered time cannot be null");
        Objects.requireNonNull(lastHeartbeatAt, "Heartbeat time cannot be null");

        if (workerName == null || workerName.isBlank()) {
            throw new IllegalArgumentException("Worker name cannot be empty");
        }

        if (hostname == null || hostname.isBlank()) {
            throw new IllegalArgumentException("Hostname cannot be empty");
        }

        if (!status.equals("ACTIVE") && !status.equals("STOPPED")) {
            throw new IllegalArgumentException("Invalid worker status: " + status);
        }

        if (lastHeartbeatAt.isBefore(registeredAt)) {
            throw new IllegalArgumentException(
                    "Heartbeat cannot be before registration"
            );
        }

        if (version < 0) {
            throw new IllegalArgumentException("Version cannot be negative");
        }
    }
}
