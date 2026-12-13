package com.workflow.persistence.application;

import com.workflow.core.execution.TaskContext;
import com.workflow.core.execution.TaskHandler;
import com.workflow.core.execution.TaskResult;

import java.time.Instant;
import java.util.Map;

public final class DemoTaskHandlers {

    private DemoTaskHandlers() {
    }

    /**
     * Handler registrations are keyed by persisted task ID.
     * Keep these IDs consistent with the submitted workflow definition.
     */
    public static Map<String, TaskHandler> create() {
        return Map.of(
                "demo-greeting",
                DemoTaskHandlers::executeGreeting
        );
    }

    private static TaskResult executeGreeting(TaskContext context) {
        context.throwIfCancellationRequested();

        String message = "Hello from the Distributed Workflow Engine!";

        System.out.println(
                "[TASK] Executing " + context.taskId()
        );

        System.out.println("[TASK] " + message);

        return TaskResult.of(
                Map.of(
                        "message", message,
                        "processedAt", Instant.now().toString(),
                        "taskId", context.taskId()
                )
        );
    }
}