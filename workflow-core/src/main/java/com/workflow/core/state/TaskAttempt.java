
package com.workflow.core.state;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public record TaskAttempt(
        int attemptNumber,
        AttemptStatus status,
        Instant startedAt,
        Instant completedAt,
        String errorMessage
) {

    public TaskAttempt {
        if (attemptNumber <= 0) {
            throw new IllegalArgumentException(
                    "Attempt number must be positive"
            );
        }

        Objects.requireNonNull(status, "Attempt status cannot be null");
        Objects.requireNonNull(startedAt, "Start time cannot be null");

        if (completedAt != null && completedAt.isBefore(startedAt)) {
            throw new IllegalArgumentException(
                    "Completion time cannot be before start time"
            );
        }

        if (status == AttemptStatus.RUNNING && completedAt != null) {
            throw new IllegalArgumentException(
                    "Running attempt cannot have a completion time"
            );
        }

        if (status != AttemptStatus.RUNNING && completedAt == null) {
            throw new IllegalArgumentException(
                    "Finished attempt must have a completion time"
            );
        }
    }

    public static TaskAttempt start(int attemptNumber) {
        return new TaskAttempt(
                attemptNumber,
                AttemptStatus.RUNNING,
                Instant.now(),
                null,
                null
        );
    }

    public TaskAttempt complete() {
        ensureRunning();

        return new TaskAttempt(
                attemptNumber,
                AttemptStatus.COMPLETED,
                startedAt,
                Instant.now(),
                null
        );
    }

    public TaskAttempt fail(String errorMessage) {
        ensureRunning();

        return new TaskAttempt(
                attemptNumber,
                AttemptStatus.FAILED,
                startedAt,
                Instant.now(),
                errorMessage
        );
    }

    public long durationMillis() {
        if (completedAt == null) {
            throw new IllegalStateException(
                    "Running attempt has no final duration"
            );
        }

        return Duration.between(startedAt, completedAt).toMillis();
    }

    private void ensureRunning() {
        if (status != AttemptStatus.RUNNING) {
            throw new IllegalStateException(
                    "Only running attempts can be completed or failed"
            );
        }
    }
}
