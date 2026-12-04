package com.workflow.core.execution;

import com.workflow.core.state.TaskStatus;

import java.time.Instant;

public record TaskExecutionRecord(
        String taskId,
        TaskStatus status,
        Instant startedAt,
        Instant completedAt,
        long durationMillis,
        TaskResult result,
        String failure
) {
}
