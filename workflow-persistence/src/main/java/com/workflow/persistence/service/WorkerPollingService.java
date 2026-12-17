
package com.workflow.persistence.service;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public class WorkerPollingService {

    private final TaskClaimService taskClaimService;

    public WorkerPollingService(TaskClaimService taskClaimService) {
        this.taskClaimService =
                Objects.requireNonNull(taskClaimService);
    }

    public Optional<TaskClaim> pollOnce(
            UUID workerId,
            Instant now,
            Duration leaseDuration
    ) throws SQLException {

        validate(workerId, now, leaseDuration);

        return taskClaimService.claimNextReadyTask(
                workerId,
                now,
                leaseDuration
        );
    }

    /**
     * Polls only tasks belonging to the specified workflow.
     */
    public Optional<TaskClaim> pollOnce(
            UUID workerId,
            Instant now,
            Duration leaseDuration,
            UUID workflowExecutionId
    ) throws SQLException {

        validate(workerId, now, leaseDuration);

        Objects.requireNonNull(
                workflowExecutionId,
                "Workflow execution ID cannot be null"
        );

        return taskClaimService.claimNextReadyTask(
                workerId,
                now,
                leaseDuration,
                workflowExecutionId
        );
    }

    private static void validate(
            UUID workerId,
            Instant now,
            Duration leaseDuration
    ) {
        Objects.requireNonNull(workerId, "Worker ID cannot be null");
        Objects.requireNonNull(now, "Current time cannot be null");
        Objects.requireNonNull(
                leaseDuration,
                "Lease duration cannot be null"
        );

        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException(
                    "Lease duration must be positive"
            );
        }
    }
}
