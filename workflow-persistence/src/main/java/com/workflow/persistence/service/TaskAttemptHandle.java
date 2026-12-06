
package com.workflow.persistence.service;

import com.workflow.core.state.TaskAttempt;

import java.util.UUID;

public record TaskAttemptHandle(
        UUID id,
        UUID taskExecutionId,
        String workerId,
        TaskAttempt attempt
) {
    public TaskAttemptHandle {
        if (id == null || taskExecutionId == null || attempt == null) {
            throw new IllegalArgumentException(
                    "Attempt handle fields cannot be null"
            );
        }
    }
}
