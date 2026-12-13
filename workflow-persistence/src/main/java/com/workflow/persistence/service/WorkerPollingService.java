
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

    /**
     * Performs one polling cycle for a worker.
     *
     * Returns a claimed task when eligible work is available.
     * Returns Optional.empty() when no task is currently available.
     */
    public Optional<TaskClaim> pollOnce(
            UUID workerId,
            Instant now,
            Duration leaseDuration
    ) throws SQLException {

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

        return taskClaimService.claimNextReadyTask(
                workerId,
                now,
                leaseDuration
        );
    }
}

