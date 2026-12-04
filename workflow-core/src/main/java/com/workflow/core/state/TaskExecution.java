package com.workflow.core.state;

import java.util.Objects;

public record TaskExecution(
        String taskId,
        TaskStatus status
) {

    public TaskExecution {

        Objects.requireNonNull(taskId, "Task ID cannot be null");
        Objects.requireNonNull(status, "Status cannot be null");

        if (taskId.isBlank()) {
            throw new IllegalArgumentException(
                    "Task ID cannot be blank"
            );
        }
    }

    public static TaskExecution create(String taskId) {
        return new TaskExecution(taskId, TaskStatus.PENDING);
    }

    public TaskExecution transitionTo(
            TaskStatus next,
            TaskStateMachine stateMachine
    ) {

        Objects.requireNonNull(stateMachine);

        TaskStatus updatedStatus =
                stateMachine.transition(status, next);

        return new TaskExecution(taskId, updatedStatus);
    }
}
