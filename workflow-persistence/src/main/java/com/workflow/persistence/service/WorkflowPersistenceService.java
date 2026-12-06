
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
        this.connectionFactory =
                Objects.requireNonNull(connectionFactory);

        this.workflowRepository =
                Objects.requireNonNull(workflowRepository);

        this.taskRepository =
                Objects.requireNonNull(taskRepository);

        this.dependencyRepository =
                Objects.requireNonNull(dependencyRepository);
    }

    /**
     * Persists a workflow execution, its tasks, and its dependencies
     * atomically using one PostgreSQL transaction.
     *
     * Returns a context containing the database UUID associated
     * with each task ID.
     *
     * The context is returned only after the transaction commits.
     */
    public WorkflowPersistenceContext saveWorkflow(
            WorkflowExecutionData workflow,
            List<TaskExecutionData> tasks,
            List<TaskDependencyData> dependencies
    ) throws SQLException {

        validateInput(workflow, tasks, dependencies);

        /*
         * Build the task ID -> database execution UUID mapping.
         * Duplicate task IDs are rejected before touching the database.
         */
        Map<String, UUID> taskExecutionIds = new HashMap<>();

        for (TaskExecutionData task : tasks) {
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

        /*
         * All workflow-related inserts share one transaction.
         */
        try (Connection connection = connectionFactory.getConnection()) {

            connection.setAutoCommit(false);

            try {
                // 1. Insert the parent workflow execution.
                workflowRepository.save(
                        connection,
                        workflow
                );

                // 2. Insert task executions.
                // Task rows must exist before dependency rows because
                // task_dependencies contains foreign keys to task_executions.
                for (TaskExecutionData task : tasks) {
                    taskRepository.save(
                            connection,
                            task
                    );
                }

                // 3. Insert dependency edges.
                dependencyRepository.saveAll(
                        connection,
                        workflow.id(),
                        dependencies
                );

                // 4. Commit all changes atomically.
                connection.commit();

            } catch (SQLException | RuntimeException exception) {

                try {
                    connection.rollback();
                } catch (SQLException rollbackException) {
                    exception.addSuppressed(rollbackException);
                }

                throw exception;
            }
        }

        /*
         * The transaction has committed successfully.
         * It is now safe to give the caller a context for attempt records.
         */
        return new WorkflowPersistenceContext(
                workflow.id(),
                taskExecutionIds
        );
    }

    private static void validateInput(
            WorkflowExecutionData workflow,
            List<TaskExecutionData> tasks,
            List<TaskDependencyData> dependencies
    ) {
        Objects.requireNonNull(
                workflow,
                "Workflow cannot be null"
        );

        Objects.requireNonNull(
                tasks,
                "Tasks cannot be null"
        );

        Objects.requireNonNull(
                dependencies,
                "Dependencies cannot be null"
        );

        UUID workflowId = workflow.id();

        for (TaskExecutionData task : tasks) {
            Objects.requireNonNull(
                    task,
                    "Task cannot be null"
            );

            if (!workflowId.equals(task.workflowExecutionId())) {
                throw new IllegalArgumentException(
                        "Every task must belong to the supplied workflow"
                );
            }
        }

        for (TaskDependencyData dependency : dependencies) {
            Objects.requireNonNull(
                    dependency,
                    "Dependency cannot be null"
            );

            if (!workflowId.equals(dependency.workflowExecutionId())) {
                throw new IllegalArgumentException(
                        "Every dependency must belong to the supplied workflow"
                );
            }
        }
    }
}
