
package com.workflow.persistence.application;

import com.workflow.core.execution.TaskContext;
import com.workflow.core.execution.TaskHandler;
import com.workflow.core.execution.TaskResult;

import java.time.Instant;
import java.util.Map;

public final class DemoTaskHandlers {

    private DemoTaskHandlers() {
    }

    public static Map<String, TaskHandler> create() {
        return Map.of(
                "demo-greeting",
                DemoTaskHandlers::executeGreeting,

                "task-a",
                DemoTaskHandlers::executeTaskA,

                 "task-b",
                DemoTaskHandlers::executeTaskB,

                "slow-task",
                context -> {
                    System.out.println("[TASK] slow-task started");
                    for (int i = 0; i < 60; i++) {
                        context.throwIfCancellationRequested();
                        Thread.sleep(1000);
                    }
                    return TaskResult.of(Map.of("done", true));
                }
        );
    }

    private static TaskResult executeGreeting(TaskContext context) {
        context.throwIfCancellationRequested();

        String message =
                "Hello from the Distributed Workflow Engine!";

        System.out.println("[TASK] Executing " + context.taskId());
        System.out.println("[TASK] " + message);

        return TaskResult.of(
                Map.of(
                        "message", message,
                        "processedAt", Instant.now().toString(),
                        "taskId", context.taskId()
                )
        );
    }

    private static TaskResult executeTaskA(TaskContext context) {
        context.throwIfCancellationRequested();

        String message = "Hello from task-a";

        System.out.println("[TASK] Executing task-a");
        System.out.println("[TASK] Producing message: " + message);

        return TaskResult.of(
                Map.of(
                        "message", message,
                        "producedBy", "task-a",
                        "processedAt", Instant.now().toString()
                )
        );
    }

    private static TaskResult executeTaskB(TaskContext context) {
        context.throwIfCancellationRequested();

        String receivedMessage = String.valueOf(
                context.getDependencyOutput("task-a", "message")
        );

        if (receivedMessage == null) {
            throw new IllegalStateException(
                    "task-b did not receive the message from task-a"
            );
        }

        System.out.println("[TASK] Executing task-b");
        System.out.println(
                "[TASK] Received from task-a: " + receivedMessage
        );

        return TaskResult.of(
                Map.of(
                        "receivedMessage", receivedMessage,
                        "processedBy", "task-b",
                        "processedAt", Instant.now().toString()
                )
        );
    }
}
