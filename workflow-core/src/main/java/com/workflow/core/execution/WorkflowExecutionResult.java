package com.workflow.core.execution;

import com.workflow.core.state.TaskStatus;

import java.util.Map;

public record WorkflowExecutionResult(
        String workflowId,
        Map<String, TaskStatus> taskStatuses,
        Map<String, String> failures,
        Map<String, TaskResult> taskResults
) {

    public WorkflowExecutionResult {
        taskStatuses = Map.copyOf(taskStatuses);
        failures = Map.copyOf(failures);
        taskResults = Map.copyOf(taskResults);
    }

    public boolean isSuccessful() {
        return failures.isEmpty()
                && taskStatuses.values().stream()
                .allMatch(status -> status == TaskStatus.COMPLETED);
    }

    public long completedTasks() {
        return taskStatuses.values().stream()
                .filter(status -> status == TaskStatus.COMPLETED)
                .count();
    }

    public long failedTasks() {
        return taskStatuses.values().stream()
                .filter(status -> status == TaskStatus.FAILED)
                .count();
    }

    public long blockedTasks() {
        return taskStatuses.values().stream()
                .filter(status -> status == TaskStatus.BLOCKED)
                .count();
    }

    public TaskResult getTaskResult(String taskId) {
        TaskResult result = taskResults.get(taskId);

        if (result == null) {
            throw new IllegalArgumentException(
                    "No result available for task: " + taskId
            );
        }

        return result;
    }
}