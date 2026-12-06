
package com.workflow.core.execution;

import java.time.Instant;

/**
 * Receives workflow and task lifecycle events.
 *
 * Implementations may persist these events. The executor invokes callbacks
 * synchronously so a persistence failure prevents execution from silently
 * diverging from the durable state.
 */
public interface WorkflowLifecycleListener {

    void onWorkflowStarted(Instant startedAt);

    void onTaskReady(String taskId);

    void onTaskStarted(String taskId, Instant startedAt);

    void onTaskCompleted(
            String taskId,
            Instant completedAt,
            long durationMillis,
            TaskResult result
    );

    void onTaskFailed(
            String taskId,
            Instant completedAt,
            long durationMillis,
            String failureMessage
    );

    void onTaskBlocked(String taskId, Instant completedAt);

    void onWorkflowCompleted(
            Instant completedAt,
            int maxObservedConcurrency
    );

    void onWorkflowFailed(
            Instant completedAt,
            int maxObservedConcurrency
    );

    WorkflowLifecycleListener NOOP = new WorkflowLifecycleListener() {
        @Override
        public void onWorkflowStarted(Instant startedAt) {}

        @Override
        public void onTaskReady(String taskId) {}

        @Override
        public void onTaskStarted(String taskId, Instant startedAt) {}

        @Override
        public void onTaskCompleted(
                String taskId,
                Instant completedAt,
                long durationMillis,
                TaskResult result
        ) {}

        @Override
        public void onTaskFailed(
                String taskId,
                Instant completedAt,
                long durationMillis,
                String failureMessage
        ) {}

        @Override
        public void onTaskBlocked(String taskId, Instant completedAt) {}

        @Override
        public void onWorkflowCompleted(
                Instant completedAt,
                int maxObservedConcurrency
        ) {}

        @Override
        public void onWorkflowFailed(
                Instant completedAt,
                int maxObservedConcurrency
        ) {}
    };
}
