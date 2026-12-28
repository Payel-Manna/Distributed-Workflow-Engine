
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskDependencyData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PostgresTaskDependencyRepositoryTest {

    private final DatabaseConnectionFactory connectionFactory =
            new DatabaseConnectionFactory(
                    DatabaseConfig.fromEnvironment()
            );

    private final PostgresWorkflowExecutionRepository workflowRepository =
            new PostgresWorkflowExecutionRepository(connectionFactory);

    private final PostgresTaskExecutionRepository taskRepository =
            new PostgresTaskExecutionRepository(connectionFactory);

    private final PostgresTaskDependencyRepository dependencyRepository =
            new PostgresTaskDependencyRepository(connectionFactory);

     @AfterEach
void tearDown() {
    if (connectionFactory != null) {
        connectionFactory.close();
    }
}
       
    @Test
    void shouldSaveAndRetrieveDependencies() throws Exception {

        UUID workflowId = UUID.randomUUID();
        Instant now = Instant.now();

        try {
            createWorkflow(workflowId, now);

            createTask(workflowId, "task-A");
            createTask(workflowId, "task-B");
            createTask(workflowId, "task-C");

            List<TaskDependencyData> dependencies = List.of(
                    new TaskDependencyData(
                            workflowId,
                            "task-B",
                            "task-A"
                    ),
                    new TaskDependencyData(
                            workflowId,
                            "task-C",
                            "task-B"
                    )
            );

            dependencyRepository.saveAll(workflowId, dependencies);

            List<TaskDependencyData> saved =
                    dependencyRepository.findByWorkflowExecutionId(
                            workflowId
                    );

            assertEquals(2, saved.size());

            // Results are ordered by task_id, then depends_on_task_id.
            assertEquals("task-B", saved.get(0).taskId());
            assertEquals("task-A", saved.get(0).dependsOnTaskId());

            assertEquals("task-C", saved.get(1).taskId());
            assertEquals("task-B", saved.get(1).dependsOnTaskId());

        } finally {
            deleteWorkflowExecution(workflowId);
        }
    }

    @Test
    void shouldRollbackEntireBatchWhenDuplicateDependencyExists()
            throws Exception {

        UUID workflowId = UUID.randomUUID();
        Instant now = Instant.now();

        try {
            createWorkflow(workflowId, now);

            createTask(workflowId, "task-A");
            createTask(workflowId, "task-B");
            createTask(workflowId, "task-C");

            List<TaskDependencyData> dependencies = List.of(
                    new TaskDependencyData(
                            workflowId,
                            "task-B",
                            "task-A"
                    ),
                    new TaskDependencyData(
                            workflowId,
                            "task-B",
                            "task-A"
                    )
            );

            assertThrows(
                    SQLException.class,
                    () -> dependencyRepository.saveAll(
                            workflowId,
                            dependencies
                    )
            );

            // The transaction must roll back the entire batch.
            List<TaskDependencyData> saved =
                    dependencyRepository.findByWorkflowExecutionId(
                            workflowId
                    );

            assertTrue(saved.isEmpty());

        } finally {
            deleteWorkflowExecution(workflowId);
        }
    }

    @Test
    void shouldRejectDependencyForNonexistentTask()
            throws Exception {

        UUID workflowId = UUID.randomUUID();
        Instant now = Instant.now();

        try {
            createWorkflow(workflowId, now);

            createTask(workflowId, "task-A");

            TaskDependencyData invalidDependency =
                    new TaskDependencyData(
                            workflowId,
                            "task-B",
                            "task-A"
                    );

            assertThrows(
                    SQLException.class,
                    () -> dependencyRepository.saveAll(
                            workflowId,
                            List.of(invalidDependency)
                    )
            );

            assertTrue(
                    dependencyRepository
                            .findByWorkflowExecutionId(workflowId)
                            .isEmpty()
            );

        } finally {
            deleteWorkflowExecution(workflowId);
        }
    }

    @Test
    void shouldRejectDependenciesFromDifferentWorkflow()
            throws Exception {

        UUID workflowId = UUID.randomUUID();
        UUID anotherWorkflowId = UUID.randomUUID();

        Instant now = Instant.now();

        try {
            createWorkflow(workflowId, now);
            createWorkflow(anotherWorkflowId, now);

            createTask(workflowId, "task-A");
            createTask(workflowId, "task-B");

            TaskDependencyData dependency =
                    new TaskDependencyData(
                            anotherWorkflowId,
                            "task-B",
                            "task-A"
                    );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> dependencyRepository.saveAll(
                            workflowId,
                            List.of(dependency)
                    )
            );

            assertTrue(
                    dependencyRepository
                            .findByWorkflowExecutionId(workflowId)
                            .isEmpty()
            );

        } finally {
            deleteWorkflowExecution(workflowId);
            deleteWorkflowExecution(anotherWorkflowId);
        }
    }

    @Test
    void shouldAllowEmptyDependencyList() throws Exception {

        UUID workflowId = UUID.randomUUID();

        dependencyRepository.saveAll(workflowId, List.of());

        assertTrue(
                dependencyRepository
                        .findByWorkflowExecutionId(workflowId)
                        .isEmpty()
        );
    }

    private void createWorkflow(UUID workflowId, Instant createdAt)
            throws Exception {

        WorkflowExecutionData workflow = new WorkflowExecutionData(
                workflowId,
                "dependency-test-workflow",
                "CREATED",
                "{\"tasks\":[]}",
                createdAt,
                null,
                null,
                0,
                0
        );

        workflowRepository.save(workflow);
    }

    private void createTask(UUID workflowId, String taskId) {

        TaskExecutionData task = new TaskExecutionData(
                UUID.randomUUID(),
                workflowId,
                taskId,
                "PENDING",
                null,
                null,
                null,
                "null",
                null,
                0
        );

        taskRepository.save(task);
    }

    private void deleteWorkflowExecution(UUID workflowId)
            throws Exception {

        String sql = """
                DELETE FROM workflow_executions
                WHERE id = ?
                """;

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(sql)) {

            statement.setObject(1, workflowId);
            statement.executeUpdate();
        }
    }
}

