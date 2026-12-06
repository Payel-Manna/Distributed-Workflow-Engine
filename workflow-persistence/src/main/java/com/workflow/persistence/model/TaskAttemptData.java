
package com.workflow.persistence.model;

import java.time.Instant;
import java.util.UUID;

public record TaskAttemptData(
        UUID id,
        UUID taskExecutionId,
        int attemptNumber,
        String status,
        String workerId,
        Instant startedAt,
        Instant completedAt,
        Long durationMillis,
        String errorMessage
) {
    public TaskAttemptData {
        if (id == null || taskExecutionId == null) {
            throw new IllegalArgumentException("Attempt IDs cannot be null");
        }

        if (attemptNumber <= 0) {
            throw new IllegalArgumentException("Attempt number must be positive");
        }

        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException("Attempt status cannot be empty");
        }

        if (durationMillis != null && durationMillis < 0) {
            throw new IllegalArgumentException("Duration cannot be negative");
        }
    }
}
