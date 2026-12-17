
package com.workflow.persistence.service;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskDependencyData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class WorkflowPersistenceService {

    private final DatabaseConnectionFactory connectionFactory;
    private final PostgresWorkflowExecutionRepository workflowRepository;
    private final PostgresTaskExecutionRepository taskRepository;
    private final PostgresTaskDependencyRepository dependencyRepository;

    public WorkflowPersistenceService(
            DatabaseConnectionFactory connectionFactory,
            PostgresWorkflowExecutionRepository workflowRepository,
            PostgresTaskExecutionRepository taskRepository,
            PostgresTaskDependencyRepository dependencyRepository
    ) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
        this.workflowRepository = Objects.requireNonNull(workflowRepository);
        this.taskRepository = Objects.requireNonNull(taskRepository);
        this.dependencyRepository = Objects.requireNonNull(dependencyRepository);
    }

    public WorkflowPersistenceContext saveWorkflow(
            WorkflowExecutionData workflow,
            List<TaskExecutionData> tasks,
            List<TaskDependencyData> dependencies
    ) throws SQLException {

        Map<String, UUID> taskExecutionIds =
                validateAndBuildTaskMap(workflow, tasks, dependencies);

        try (Connection connection = connectionFactory.getConnection()) {
            connection.setAutoCommit(false);

            try {
                workflowRepository.save(connection, workflow);

                saveTasksAndDependencies(
                        connection,
                        workflow,
                        tasks,
                        dependencies
                );

                connection.commit();

            } catch (SQLException | RuntimeException exception) {
                rollback(connection, exception);
                throw exception;
            }
        }

        return new WorkflowPersistenceContext(
                workflow.id(),
                taskExecutionIds
        );
    }

    /**
     * Persists a workflow idempotently.
     *
     * The workflow insert, task inserts, dependency inserts, and
     * idempotency key are committed as one transaction.
     *
     * If the key already exists, returns the existing workflow without
     * creating any additional task or dependency rows.
     */
    public IdempotentSaveResult saveWorkflowIdempotently(
            WorkflowExecutionData workflow,
            List<TaskExecutionData> tasks,
            List<TaskDependencyData> dependencies
    ) throws SQLException {

        if (workflow.idempotencyKey() == null) {
            throw new IllegalArgumentException(
                    "An idempotency key is required"
            );
        }

        Map<String, UUID> taskExecutionIds =
                validateAndBuildTaskMap(workflow, tasks, dependencies);

        try (Connection connection = connectionFactory.getConnection()) {
            connection.setAutoCommit(false);

            try {
                boolean inserted = workflowRepository.insertIfAbsent(
                        connection,
                        workflow
                );

                if (!inserted) {
                    Optional<WorkflowExecutionData> existing =
                            workflowRepository.findByIdempotencyKey(
                                    connection,
                                    workflow.idempotencyKey()
                            );

                    WorkflowExecutionData existingWorkflow =
                            existing.orElseThrow(() ->
                                    new SQLException(
                                            "Idempotency key conflict occurred, "
                                                    + "but the existing workflow could not be found"
                                    )
                            );

                    connection.commit();

                    return new IdempotentSaveResult(
                            existingWorkflow,
                            false
                    );
                }

                saveTasksAndDependencies(
                        connection,
                        workflow,
                        tasks,
                        dependencies
                );

                connection.commit();

                return new IdempotentSaveResult(workflow, true);

            } catch (SQLException | RuntimeException exception) {
                rollback(connection, exception);
                throw exception;
            }
        }
    }

    private void saveTasksAndDependencies(
            Connection connection,
            WorkflowExecutionData workflow,
            List<TaskExecutionData> tasks,
            List<TaskDependencyData> dependencies
    ) throws SQLException {

        for (TaskExecutionData task : tasks) {
            taskRepository.save(connection, task);
        }

        dependencyRepository.saveAll(
                connection,
                workflow.id(),
                dependencies
        );
    }

    private static Map<String, UUID> validateAndBuildTaskMap(
            WorkflowExecutionData workflow,
            List<TaskExecutionData> tasks,
            List<TaskDependencyData> dependencies
    ) {

        Objects.requireNonNull(workflow, "Workflow cannot be null");
        Objects.requireNonNull(tasks, "Tasks cannot be null");
        Objects.requireNonNull(dependencies, "Dependencies cannot be null");

        UUID workflowId = workflow.id();
        Map<String, UUID> taskExecutionIds = new HashMap<>();

        for (TaskExecutionData task : tasks) {
            Objects.requireNonNull(task, "Task cannot be null");

            if (!workflowId.equals(task.workflowExecutionId())) {
                throw new IllegalArgumentException(
                        "Every task must belong to the supplied workflow"
                );
            }

            UUID previous = taskExecutionIds.put(
                    task.taskId(),
                    task.id()
            );

            if (previous != null) {
                throw new IllegalArgumentException(
                        "Duplicate task ID: " + task.taskId()
                );
            }
        }

        for (TaskDependencyData dependency : dependencies) {
            Objects.requireNonNull(dependency, "Dependency cannot be null");

            if (!workflowId.equals(dependency.workflowExecutionId())) {
                throw new IllegalArgumentException(
                        "Every dependency must belong to the supplied workflow"
                );
            }
        }

        return taskExecutionIds;
    }

    private static void rollback(
            Connection connection,
            Exception originalException
    ) {
        try {
            connection.rollback();
        } catch (SQLException rollbackException) {
            originalException.addSuppressed(rollbackException);
        }
    }

    public record IdempotentSaveResult(
            WorkflowExecutionData workflow,
            boolean created
    ) {
    }
}
