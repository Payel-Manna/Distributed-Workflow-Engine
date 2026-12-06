
package com.workflow.persistence.service;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public record WorkflowPersistenceContext(
        UUID workflowExecutionId,
        Map<String, UUID> taskExecutionIds
) {
    public WorkflowPersistenceContext {
        Objects.requireNonNull(
                workflowExecutionId,
                "Workflow execution ID cannot be null"
        );

        Objects.requireNonNull(
                taskExecutionIds,
                "Task execution IDs cannot be null"
        );

        taskExecutionIds = Map.copyOf(taskExecutionIds);

        taskExecutionIds.forEach((taskId, executionId) -> {
            if (taskId == null || taskId.isBlank()
                    || executionId == null) {
                throw new IllegalArgumentException(
                        "Task IDs and execution IDs cannot be null or blank"
                );
            }
        });
    }

    public UUID taskExecutionId(String taskId) {
        UUID executionId = taskExecutionIds.get(taskId);

        if (executionId == null) {
            throw new IllegalArgumentException(
                    "No persisted task execution found for task: "
                            + taskId
            );
        }

        return executionId;
    }
}
