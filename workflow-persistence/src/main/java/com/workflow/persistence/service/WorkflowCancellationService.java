
package com.workflow.persistence.service;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class WorkflowCancellationService {

    private static final String CANCELLATION_MESSAGE =
            "Workflow cancellation requested";

    private final DatabaseConnectionFactory connectionFactory;
    private final WorkflowExecutionRepository workflowRepository;
    private final TaskExecutionRepository taskRepository;

    public WorkflowCancellationService(
            DatabaseConnectionFactory connectionFactory,
            WorkflowExecutionRepository workflowRepository,
            TaskExecutionRepository taskRepository
    ) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
        this.workflowRepository = Objects.requireNonNull(workflowRepository);
        this.taskRepository = Objects.requireNonNull(taskRepository);
    }

    public CancellationResult cancel(UUID workflowExecutionId)
            throws SQLException {
        return cancel(workflowExecutionId, Instant.now());
    }

    public CancellationResult cancel(
            UUID workflowExecutionId,
            Instant now
    ) throws SQLException {

        Objects.requireNonNull(workflowExecutionId);
        Objects.requireNonNull(now);

        try (Connection connection = connectionFactory.getConnection()) {
            connection.setAutoCommit(false);

            try {
                WorkflowExecutionData workflow =
                        workflowRepository.findByIdForUpdate(
                                connection,
                                workflowExecutionId
                        ).orElseThrow(() ->
                                new WorkflowExecutionNotFoundException(
                                        workflowExecutionId
                                )
                        );

                String currentStatus = workflow.status();

                if ("CANCELLED".equals(currentStatus)) {
                    connection.commit();
                    return new CancellationResult(
                            workflowExecutionId,
                            "CANCELLED",
                            true
                    );
                }

                if ("COMPLETED".equals(currentStatus)
                        || "FAILED".equals(currentStatus)) {
                    throw new WorkflowCancellationConflictException(
                            "Cannot cancel a workflow in status "
                                    + currentStatus
                    );
                }

                if (!"CREATED".equals(currentStatus)
                        && !"RUNNING".equals(currentStatus)
                        && !"CANCELLING".equals(currentStatus)) {
                    throw new WorkflowCancellationConflictException(
                            "Unsupported workflow status: " + currentStatus
                    );
                }

                List<TaskExecutionData> tasks =
                        taskRepository.findByWorkflowExecutionId(
                                connection,
                                workflowExecutionId
                        );

                for (TaskExecutionData task : tasks) {
                    if (!"PENDING".equals(task.status())
                            && !"READY".equals(task.status())) {
                        continue;
                    }

                    TaskExecutionData cancelledTask =
                            new TaskExecutionData(
                                    task.id(),
                                    task.workflowExecutionId(),
                                    task.taskId(),
                                    "CANCELLED",
                                    task.startedAt(),
                                    now,
                                    task.durationMillis(),
                                    task.outputJson(),
                                    CANCELLATION_MESSAGE,
                                    task.version() + 1,
                                    null,
                                    task.priority()
                            );

                    boolean updated = taskRepository.update(
                            connection,
                            cancelledTask,
                            task.version()
                    );

                    if (!updated) {
                        throw new SQLException(
                                "Could not cancel task: " + task.id()
                        );
                    }
                }

                int runningTasks = taskRepository
                        .countRunningByWorkflowExecutionId(
                                connection,
                                workflowExecutionId
                        );

                String newStatus = runningTasks == 0
                        ? "CANCELLED"
                        : "CANCELLING";

                Instant completedAt = runningTasks == 0 ? now : null;

                WorkflowExecutionData updatedWorkflow =
                        new WorkflowExecutionData(
                                workflow.id(),
                                workflow.workflowId(),
                                newStatus,
                                workflow.definitionJson(),
                                workflow.createdAt(),
                                workflow.startedAt(),
                                completedAt,
                                workflow.maxObservedConcurrency(),
                                workflow.version() + 1,
                                workflow.idempotencyKey(),
                                workflow.requestHash()
                        );

                boolean workflowUpdated = workflowRepository.update(
                        connection,
                        updatedWorkflow,
                        workflow.version()
                );

                if (!workflowUpdated) {
                    throw new SQLException(
                            "Could not update workflow cancellation state: "
                                    + workflowExecutionId
                    );
                }

                connection.commit();

                return new CancellationResult(
                        workflowExecutionId,
                        newStatus,
                        false
                );

            } catch (SQLException | RuntimeException exception) {
                rollbackQuietly(connection, exception);
                throw exception;
            }
        }
    }

    private static void rollbackQuietly(
            Connection connection,
            Throwable originalException
    ) {
        try {
            connection.rollback();
        } catch (SQLException rollbackException) {
            originalException.addSuppressed(rollbackException);
        }
    }

    public record CancellationResult(
            UUID workflowExecutionId,
            String status,
            boolean alreadyRequested
    ) {
    }

    public static final class WorkflowExecutionNotFoundException
            extends RuntimeException {

        public WorkflowExecutionNotFoundException(UUID id) {
            super("Workflow execution not found: " + id);
        }
    }

    public static final class WorkflowCancellationConflictException
            extends RuntimeException {

        public WorkflowCancellationConflictException(String message) {
            super(message);
        }
    }
}
