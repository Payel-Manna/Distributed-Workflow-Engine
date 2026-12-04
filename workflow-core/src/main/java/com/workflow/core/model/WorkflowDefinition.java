package com.workflow.core.model;

import java.util.List;
import java.util.Objects;

public record WorkflowDefinition(
        String workflowId,
        List<TaskDefinition> tasks
) {
    public WorkflowDefinition {
        Objects.requireNonNull(workflowId, "Workflow ID cannot be null");
        Objects.requireNonNull(tasks, "Tasks cannot be null");

        tasks = List.copyOf(tasks);
    }
}