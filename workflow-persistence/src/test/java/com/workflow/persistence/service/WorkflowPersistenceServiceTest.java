package com.workflow.persistence.service;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskDependencyData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowPersistenceServiceTest {

    private DatabaseConnectionFactory connectionFactory;

    private PostgresWorkflowExecutionRepository workflowRepository;
    private PostgresTaskExecutionRepository taskRepository;
    private PostgresTaskDependencyRepository dependencyRepository;

    private WorkflowPersistenceService persistenceService;

    private UUID workflowExecutionId;

    @BeforeEach
    void setUp() {
        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        dependencyRepository =
                new PostgresTaskDependencyRepository(connectionFactory);

        persistenceService = new WorkflowPersistenceService(
                connectionFactory,
                workflowRepository,
                taskRepository,
                dependencyRepository
        );

        workflowExecutionId = UUID.randomUUID();
    }

    @AfterEach
    void cleanUp() throws SQLException {
        if (workflowExecutionId == null) {
            return;
        }

        // Foreign-key cascade removes associated tasks and dependencies.
        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "DELETE FROM workflow_executions WHERE id = ?"
             )) {

            statement.setObject(1, workflowExecutionId);
            statement.executeUpdate();
        }finally {
        if (connectionFactory != null) {
            connectionFactory.close();
        }
    }

    }

    @Test
    void shouldPersistWorkflowTasksAndDependenciesAtomically()
            throws SQLException {

        // Arrange
        WorkflowExecutionData workflow = createWorkflow();

        TaskExecutionData taskA = createTask("task-a");
        TaskExecutionData taskB = createTask("task-b");

        List<TaskExecutionData> tasks = List.of(taskA, taskB);

        TaskDependencyData dependency = new TaskDependencyData(
                workflowExecutionId,
                "task-b",
                "task-a"
        );

        List<TaskDependencyData> dependencies = List.of(dependency);

        // Act
        persistenceService.saveWorkflow(
                workflow,
                tasks,
                dependencies
        );

        // Assert: workflow exists.
        assertTrue(
                workflowRepository.findById(workflowExecutionId).isPresent(),
                "Workflow should be persisted"
        );

        // Assert: both tasks exist.
        List<TaskExecutionData> savedTasks =
                taskRepository.findByWorkflowExecutionId(
                        workflowExecutionId
                );

        assertEquals(2, savedTasks.size());

        // Assert: dependency exists.
        List<TaskDependencyData> savedDependencies =
                dependencyRepository.findByWorkflowExecutionId(
                        workflowExecutionId
                );

        assertEquals(1, savedDependencies.size());
        assertEquals(dependency, savedDependencies.get(0));
    }

    @Test
    void shouldRollbackEntireTransactionWhenDependencyInsertFails()
            throws SQLException {

        // Arrange
        WorkflowExecutionData workflow = createWorkflow();

        TaskExecutionData taskA = createTask("task-a");
        TaskExecutionData taskB = createTask("task-b");

        List<TaskExecutionData> tasks = List.of(taskA, taskB);

        // Deliberately reference a task that does not exist.
        // PostgreSQL's foreign-key constraint must reject this.
        TaskDependencyData invalidDependency = new TaskDependencyData(
                workflowExecutionId,
                "task-b",
                "missing-task"
        );

        List<TaskDependencyData> dependencies =
                List.of(invalidDependency);

        // Act + Assert: database failure should propagate.
        assertThrows(
                SQLException.class,
                () -> persistenceService.saveWorkflow(
                        workflow,
                        tasks,
                        dependencies
                )
        );

        // Assert: workflow insert was rolled back.
        assertTrue(
                workflowRepository.findById(workflowExecutionId).isEmpty(),
                "Workflow must not remain after rollback"
        );

        // Assert: task inserts were rolled back too.
        assertTrue(
                taskRepository.findByWorkflowExecutionId(
                        workflowExecutionId
                ).isEmpty(),
                "Tasks must not remain after rollback"
        );

        // Assert: no dependency was persisted.
        assertTrue(
                dependencyRepository.findByWorkflowExecutionId(
                        workflowExecutionId
                ).isEmpty(),
                "Dependencies must not remain after rollback"
        );
    }

    private WorkflowExecutionData createWorkflow() {
        return new WorkflowExecutionData(
                workflowExecutionId,
                "integration-test-workflow",
                "CREATED",
                "{\"tasks\":[]}",
                Instant.now(),
                null,
                null,
                0,
                0
        );
    }

    private TaskExecutionData createTask(String taskId) {
        return new TaskExecutionData(
                UUID.randomUUID(),
                workflowExecutionId,
                taskId,
                "PENDING",
                null,
                null,
                null,
                null,
                null,
                0
        );
    }
}