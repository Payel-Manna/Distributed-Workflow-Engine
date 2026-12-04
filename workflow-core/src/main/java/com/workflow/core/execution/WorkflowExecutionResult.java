package com.workflow.core.execution;

import com.workflow.core.state.TaskStatus;

import java.time.Instant;
import java.util.Map;

public record WorkflowExecutionResult(
        String workflowId,
        WorkflowStatus status,
        Map<String, TaskStatus> taskStatuses,
        Map<String, String> failures,
        Map<String, TaskResult> taskResults,
        Map<String, TaskExecutionRecord> taskExecutions,
        Instant startedAt,
        Instant completedAt,
        int maxObservedConcurrency
) {

    public WorkflowExecutionResult {
        taskStatuses = Map.copyOf(taskStatuses);
        failures = Map.copyOf(failures);
        taskResults = Map.copyOf(taskResults);
        taskExecutions = Map.copyOf(taskExecutions);
    }

    public boolean isSuccessful() {
        return status == WorkflowStatus.COMPLETED
                && failures.isEmpty()
                && taskStatuses.values().stream()
                .allMatch(taskStatus ->
                        taskStatus == TaskStatus.COMPLETED);
    }

    public long completedTasks() {
        return taskStatuses.values().stream()
                .filter(s -> s == TaskStatus.COMPLETED)
                .count();
    }

    public long failedTasks() {
        return taskStatuses.values().stream()
                .filter(s -> s == TaskStatus.FAILED)
                .count();
    }

    public long blockedTasks() {
        return taskStatuses.values().stream()
                .filter(s -> s == TaskStatus.BLOCKED)
                .count();
    }

    public long durationMillis() {
        return java.time.Duration.between(
                startedAt,
                completedAt
        ).toMillis();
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