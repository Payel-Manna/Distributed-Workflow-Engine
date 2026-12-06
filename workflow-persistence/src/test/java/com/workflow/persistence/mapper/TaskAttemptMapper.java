
package com.workflow.persistence.mapper;

import com.workflow.core.state.AttemptStatus;
import com.workflow.core.state.TaskAttempt;
import com.workflow.persistence.model.TaskAttemptData;

import java.util.UUID;

public final class TaskAttemptMapper {

    private TaskAttemptMapper() {
    }

    // New API: preserves an existing attempt ID.
    public static TaskAttemptData toData(
            UUID id,
            UUID taskExecutionId,
            String workerId,
            TaskAttempt attempt
    ) {

        if (id == null || taskExecutionId == null || attempt == null) {
            throw new IllegalArgumentException(
                    "Attempt mapping arguments cannot be null"
            );
        }

        Long duration = attempt.status() == AttemptStatus.RUNNING
                ? null
                : attempt.durationMillis();

        return new TaskAttemptData(
                id,
                taskExecutionId,
                attempt.attemptNumber(),
                attempt.status().name(),
                workerId,
                attempt.startedAt(),
                attempt.completedAt(),
                duration,
                attempt.errorMessage()
        );
    }

    // Backward-compatible API for existing callers and tests.
    public static TaskAttemptData toData(
            UUID taskExecutionId,
            String workerId,
            TaskAttempt attempt
    ) {
        return toData(
                UUID.randomUUID(),
                taskExecutionId,
                workerId,
                attempt
        );
    }

    public static TaskAttempt toDomain(TaskAttemptData data) {

        if (data == null) {
            throw new IllegalArgumentException(
                    "Attempt data cannot be null"
            );
        }

        return new TaskAttempt(
                data.attemptNumber(),
                AttemptStatus.valueOf(data.status()),
                data.startedAt(),
                data.completedAt(),
                data.errorMessage()
        );
    }
}
