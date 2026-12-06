
package com.workflow.persistence.service;

import com.workflow.core.execution.TaskAttemptListener;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

public final class PostgresTaskAttemptListener
        implements TaskAttemptListener {

    private final WorkflowPersistenceContext context;
    private final TaskAttemptPersistenceService attemptService;
    private final String workerId;

    public PostgresTaskAttemptListener(
            WorkflowPersistenceContext context,
            TaskAttemptPersistenceService attemptService,
            String workerId
    ) {
        this.context = Objects.requireNonNull(context);
        this.attemptService = Objects.requireNonNull(attemptService);

        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException(
                    "Worker ID cannot be null or blank"
            );
        }

        this.workerId = workerId;
    }

    @Override
    public AttemptHandle onAttemptStarted(
            String taskId,
            int attemptNumber
    ) {
        UUID taskExecutionId = context.taskExecutionId(taskId);

        try {
            TaskAttemptHandle handle =
                    attemptService.startAttempt(
                            taskExecutionId,
                            workerId,
                            attemptNumber
                    );

            return new PersistedAttemptHandle(handle);

        } catch (SQLException exception) {
            throw new AttemptPersistenceException(
                    "Failed to persist attempt start for task: " + taskId,
                    exception
            );
        }
    }

    @Override
    public void onAttemptSucceeded(AttemptHandle handle) {
        TaskAttemptHandle persistenceHandle = unwrap(handle);

        try {
            attemptService.completeAttempt(persistenceHandle);
        } catch (SQLException exception) {
            throw new AttemptPersistenceException(
                    "Failed to persist successful attempt",
                    exception
            );
        }
    }

    @Override
    public void onAttemptFailed(
            AttemptHandle handle,
            Throwable failure
    ) {
        Objects.requireNonNull(failure);

        TaskAttemptHandle persistenceHandle = unwrap(handle);

        try {
            attemptService.failAttempt(
                    persistenceHandle,
                    failure.toString()
            );
        } catch (SQLException exception) {
            throw new AttemptPersistenceException(
                    "Failed to persist failed attempt",
                    exception
            );
        }
    }

    private static TaskAttemptHandle unwrap(AttemptHandle handle) {
        if (!(handle instanceof PersistedAttemptHandle persisted)) {
            throw new IllegalArgumentException(
                    "Invalid attempt handle"
            );
        }

        return persisted.handle();
    }

    private record PersistedAttemptHandle(
            TaskAttemptHandle handle
    ) implements AttemptHandle {

        private PersistedAttemptHandle {
            Objects.requireNonNull(handle);
        }
    }

    public static final class AttemptPersistenceException
            extends RuntimeException {

        public AttemptPersistenceException(
                String message,
                Throwable cause
        ) {
            super(message, cause);
        }
    }
}
