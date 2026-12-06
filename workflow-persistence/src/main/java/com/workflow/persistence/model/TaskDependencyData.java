
package com.workflow.persistence.model;

import java.util.UUID;

public record TaskDependencyData(
        UUID workflowExecutionId,
        String taskId,
        String dependsOnTaskId
) {
    public TaskDependencyData {
        if (workflowExecutionId == null) {
            throw new IllegalArgumentException(
                    "Workflow execution ID cannot be null"
            );
        }

        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("Task ID cannot be empty");
        }

        if (dependsOnTaskId == null || dependsOnTaskId.isBlank()) {
            throw new IllegalArgumentException(
                    "Dependency task ID cannot be empty"
            );
        }

        if (taskId.equals(dependsOnTaskId)) {
            throw new IllegalArgumentException(
                    "A task cannot depend on itself"
            );
        }
    }
}
