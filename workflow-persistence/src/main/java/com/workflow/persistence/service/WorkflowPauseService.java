package com.workflow.persistence.service;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public final class WorkflowPauseService {

    private final DatabaseConnectionFactory connectionFactory;
    private final WorkflowExecutionRepository workflowRepository;
    private final TaskExecutionRepository taskRepository;

    public WorkflowPauseService(
            DatabaseConnectionFactory connectionFactory,
            WorkflowExecutionRepository workflowRepository,
            TaskExecutionRepository taskRepository
    ) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
        this.workflowRepository = Objects.requireNonNull(workflowRepository);
        this.taskRepository = Objects.requireNonNull(taskRepository);
    }

    public PauseResult pause(UUID workflowExecutionId) throws SQLException {
        return pause(workflowExecutionId, Instant.now());
    }

    public PauseResult pause(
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
                                new WorkflowPauseNotFoundException(
                                        workflowExecutionId
                                )
                        );

                String status = workflow.status();

                if ("PAUSED".equals(status)
                        || "PAUSING".equals(status)) {
                    connection.commit();
                    return new PauseResult(
                            workflow.id(),
                            status,
                            true
                    );
                }

                if (!"CREATED".equals(status)
                        && !"RUNNING".equals(status)) {
                    throw new WorkflowPauseConflictException(
                            "Cannot pause workflow in status " + status
                    );
                }

                int runningTasks =
                        taskRepository.countRunningByWorkflowExecutionId(
                                connection,
                                workflowExecutionId
                        );

                String newStatus =
                        runningTasks == 0 ? "PAUSED" : "PAUSING";

                updateWorkflow(connection, workflow, newStatus);

                connection.commit();

                return new PauseResult(
                        workflow.id(),
                        newStatus,
                        false
                );

            } catch (SQLException | RuntimeException exception) {
                rollbackQuietly(connection, exception);
                throw exception;
            }
        }
    }

    public PauseResult resume(UUID workflowExecutionId)
            throws SQLException {
        return resume(workflowExecutionId, Instant.now());
    }

    public PauseResult resume(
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
                                new WorkflowPauseNotFoundException(
                                        workflowExecutionId
                                )
                        );

                if (!"PAUSED".equals(workflow.status())) {
                    throw new WorkflowPauseConflictException(
                            "Cannot resume workflow in status "
                                    + workflow.status()
                                    + "; workflow must be PAUSED"
                    );
                }

                if (workflow.deadlineAt() != null
                        && !now.isBefore(workflow.deadlineAt())) {
                    throw new WorkflowPauseConflictException(
                            "Cannot resume workflow after its deadline"
                    );
                }

                WorkflowExecutionData resumed =
                        new WorkflowExecutionData(
                                workflow.id(),
                                workflow.workflowId(),
                                "RUNNING",
                                workflow.definitionJson(),
                                workflow.createdAt(),
                                workflow.startedAt(),
                                null,
                                workflow.deadlineAt(),
                                workflow.maxObservedConcurrency(),
                                workflow.version() + 1,
                                workflow.idempotencyKey(),
                                workflow.requestHash()
                        );

                if (!workflowRepository.update(
                        connection,
                        resumed,
                        workflow.version()
                )) {
                    throw new SQLException(
                            "Concurrent workflow update detected: "
                                    + workflow.id()
                    );
                }

                taskRepository.activateEligiblePendingTasks(
                        connection,
                        workflowExecutionId
                );

                connection.commit();

                return new PauseResult(
                        workflow.id(),
                        "RUNNING",
                        false
                );

            } catch (SQLException | RuntimeException exception) {
                rollbackQuietly(connection, exception);
                throw exception;
            }
        }
    }

    private void updateWorkflow(
            Connection connection,
            WorkflowExecutionData current,
            String status
    ) throws SQLException {

        WorkflowExecutionData updated =
                new WorkflowExecutionData(
                        current.id(),
                        current.workflowId(),
                        status,
                        current.definitionJson(),
                        current.createdAt(),
                        current.startedAt(),
                        null,
                        current.deadlineAt(),
                        current.maxObservedConcurrency(),
                        current.version() + 1,
                        current.idempotencyKey(),
                        current.requestHash()
                );

        if (!workflowRepository.update(
                connection,
                updated,
                current.version()
        )) {
            throw new SQLException(
                    "Concurrent workflow update detected: " + current.id()
            );
        }
    }

    private static void rollbackQuietly(
            Connection connection,
            Exception original
    ) {
        try {
            connection.rollback();
        } catch (SQLException rollbackException) {
            original.addSuppressed(rollbackException);
        }
    }

    public record PauseResult(
            UUID workflowExecutionId,
            String status,
            boolean alreadyRequested
    ) {}

    public static final class WorkflowPauseNotFoundException
            extends RuntimeException {
        public WorkflowPauseNotFoundException(UUID id) {
            super("Workflow execution not found: " + id);
        }
    }

    public static final class WorkflowPauseConflictException
            extends RuntimeException {
        public WorkflowPauseConflictException(String message) {
            super(message);
        }
    }
}
