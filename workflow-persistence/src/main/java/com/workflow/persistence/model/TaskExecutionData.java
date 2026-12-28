package com.workflow.persistence.model;

import java.time.Instant;
import java.util.UUID;

public record TaskExecutionData(
        UUID id,
        UUID workflowExecutionId,
        String taskId,
        String status,
        Instant startedAt,
        Instant completedAt,
        Long durationMillis,
        String outputJson,
        String failureMessage,
        long version,
        Instant nextRetryAt,
        int priority
) {

    public TaskExecutionData {
        if (id == null || workflowExecutionId == null) {
            throw new IllegalArgumentException(
                    "Execution IDs cannot be null"
            );
        }

        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("Task ID cannot be empty");
        }

        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException("Status cannot be empty");
        }

        if (durationMillis != null && durationMillis < 0) {
            throw new IllegalArgumentException("Duration cannot be negative");
        }

        if (version < 0) {
            throw new IllegalArgumentException("Version cannot be negative");
        }
    }

    public TaskExecutionData(
            UUID id,
            UUID workflowExecutionId,
            String taskId,
            String status,
            Instant startedAt,
            Instant completedAt,
            Long durationMillis,
            String outputJson,
            String failureMessage,
            long version,
            Instant nextRetryAt
    ) {
        this(
                id,
                workflowExecutionId,
                taskId,
                status,
                startedAt,
                completedAt,
                durationMillis,
                outputJson,
                failureMessage,
                version,
                nextRetryAt,
                0
        );
    }

    public TaskExecutionData(
            UUID id,
            UUID workflowExecutionId,
            String taskId,
            String status,
            Instant startedAt,
            Instant completedAt,
            Long durationMillis,
            String outputJson,
            String failureMessage,
            long version
    ) {
        this(
                id,
                workflowExecutionId,
                taskId,
                status,
                startedAt,
                completedAt,
                durationMillis,
                outputJson,
                failureMessage,
                version,
                null,
                0
        );
    }
}