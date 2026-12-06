
package com.workflow.persistence.model;

import java.time.Instant;
import java.util.UUID;

public record WorkflowExecutionData(
        UUID id,
        String workflowId,
        String status,
        String definitionJson,
        Instant createdAt,
        Instant startedAt,
        Instant completedAt,
        int maxObservedConcurrency,
        long version
) {
    public WorkflowExecutionData {
        if (id == null) {
            throw new IllegalArgumentException("Execution ID cannot be null");
        }

        if (workflowId == null || workflowId.isBlank()) {
            throw new IllegalArgumentException("Workflow ID cannot be empty");
        }

        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException("Status cannot be empty");
        }

        if (definitionJson == null || definitionJson.isBlank()) {
            throw new IllegalArgumentException("Definition JSON cannot be empty");
        }

        if (createdAt == null) {
            throw new IllegalArgumentException("Created timestamp cannot be null");
        }

        if (maxObservedConcurrency < 0 || version < 0) {
            throw new IllegalArgumentException("Invalid concurrency or version");
        }
    }
}

