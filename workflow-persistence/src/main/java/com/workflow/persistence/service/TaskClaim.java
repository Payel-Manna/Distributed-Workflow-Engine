
package com.workflow.persistence.service;

import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.worker.model.WorkerLease;

import java.util.Objects;

/**
 * Represents a task successfully claimed by a worker.
 */
public record TaskClaim(
        TaskExecutionData taskExecution,
        WorkerLease lease,
        TaskAttemptData attempt
) {
    public TaskClaim {
        Objects.requireNonNull(taskExecution, "Task execution cannot be null");
        Objects.requireNonNull(lease, "Lease cannot be null");
        Objects.requireNonNull(attempt, "Attempt cannot be null");
    }
}

