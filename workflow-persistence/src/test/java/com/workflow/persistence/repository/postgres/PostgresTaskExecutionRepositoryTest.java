

package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PostgresTaskExecutionRepositoryTest {

    private final DatabaseConnectionFactory connectionFactory =
            new DatabaseConnectionFactory(
                    DatabaseConfig.fromEnvironment()
            );

    private final PostgresWorkflowExecutionRepository workflowRepository =
            new PostgresWorkflowExecutionRepository(connectionFactory);

    private final PostgresTaskExecutionRepository taskRepository =
            new PostgresTaskExecutionRepository(connectionFactory);


      @AfterEach
void tearDown() {
    if (connectionFactory != null) {
        connectionFactory.close();
    }
}
      
    @Test
    void shouldSaveFindAndUpdateTaskExecution() throws Exception {

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        Instant createdAt = Instant.now();

        WorkflowExecutionData workflow = new WorkflowExecutionData(
                workflowExecutionId,
                "task-test-workflow",
                "CREATED",
                "{\"tasks\":[]}",
                createdAt,
                null,
                null,
                0,
                0
        );

        try {
            workflowRepository.save(workflow);

            TaskExecutionData initial = new TaskExecutionData(
                    taskExecutionId,
                    workflowExecutionId,
                    "task-1",
                    "PENDING",
                    null,
                    null,
                    null,
                    null,
                    null,
                    0
            );

            taskRepository.save(initial);

            TaskExecutionData saved =
                    taskRepository.findById(taskExecutionId).orElseThrow();

            assertEquals("task-1", saved.taskId());
            assertEquals("PENDING", saved.status());
            assertEquals(0, saved.version());

            Instant startedAt = Instant.now();
            Instant completedAt = startedAt.plusMillis(150);

            TaskExecutionData updated = new TaskExecutionData(
                    taskExecutionId,
                    workflowExecutionId,
                    "task-1",
                    "COMPLETED",
                    startedAt,
                    completedAt,
                    150L,
                    "{\"result\":\"success\"}",
                    null,
                    0
            );

            assertTrue(taskRepository.update(updated, 0));

            TaskExecutionData afterUpdate =
                    taskRepository.findById(taskExecutionId).orElseThrow();

            assertEquals("COMPLETED", afterUpdate.status());
            assertEquals(150L, afterUpdate.durationMillis());
            assertEquals(
                    "{\"result\": \"success\"}",
                    afterUpdate.outputJson().replaceAll("\\s+", " ")
            );
            assertEquals(1, afterUpdate.version());

            assertFalse(taskRepository.update(updated, 0));

            List<TaskExecutionData> tasks =
                    taskRepository.findByWorkflowExecutionId(
                            workflowExecutionId
                    );

            assertEquals(1, tasks.size());
            assertEquals("task-1", tasks.get(0).taskId());

        } finally {
            deleteWorkflowExecution(workflowExecutionId);
        }
    }

    @Test
    void shouldPersistAndRetrieveNextRetryAt() throws Exception {

        UUID workflowId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();

        Instant retryAt = Instant.now()
                .plusSeconds(30)
                .truncatedTo(ChronoUnit.MICROS);

        try {
            createWorkflow(workflowId);

            TaskExecutionData task = new TaskExecutionData(
                    taskId,
                    workflowId,
                    "retry-task",
                    "READY",
                    null,
                    null,
                    null,
                    null,
                    "Temporary failure",
                    0,
                    retryAt
            );

            taskRepository.save(task);

            TaskExecutionData saved =
                    taskRepository.findById(taskId).orElseThrow();

            assertEquals(retryAt, saved.nextRetryAt());

            List<TaskExecutionData> tasks =
                    taskRepository.findByWorkflowExecutionId(workflowId);

            assertEquals(1, tasks.size());
            assertEquals(retryAt, tasks.get(0).nextRetryAt());

        } finally {
            deleteWorkflowExecution(workflowId);
        }
    }

    @Test
    void shouldUpdateNextRetryAtUsingOptimisticLocking() throws Exception {

        UUID workflowId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();

        Instant initialRetryAt = Instant.now()
                .plusSeconds(30)
                .truncatedTo(ChronoUnit.MICROS);

        Instant updatedRetryAt = initialRetryAt
                .plusSeconds(60);

        try {
            createWorkflow(workflowId);

            TaskExecutionData initial = new TaskExecutionData(
                    taskId,
                    workflowId,
                    "retry-task",
                    "READY",
                    null,
                    null,
                    null,
                    null,
                    "Temporary failure",
                    0,
                    initialRetryAt
            );

            taskRepository.save(initial);

            TaskExecutionData updated = new TaskExecutionData(
                    taskId,
                    workflowId,
                    "retry-task",
                    "READY",
                    null,
                    null,
                    null,
                    null,
                    "Another temporary failure",
                    0,
                    updatedRetryAt
            );

            assertTrue(taskRepository.update(updated, 0));

            TaskExecutionData saved =
                    taskRepository.findById(taskId).orElseThrow();

            assertEquals(updatedRetryAt, saved.nextRetryAt());
            assertEquals(1, saved.version());

            // A stale update must not overwrite the newer deadline.
            assertFalse(taskRepository.update(initial, 0));

            TaskExecutionData afterStaleUpdate =
                    taskRepository.findById(taskId).orElseThrow();

            assertEquals(updatedRetryAt, afterStaleUpdate.nextRetryAt());
            assertEquals(1, afterStaleUpdate.version());

        } finally {
            deleteWorkflowExecution(workflowId);
        }
    }

    @Test
    void shouldPreserveNullNextRetryAt() throws Exception {

        UUID workflowId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();

        try {
            createWorkflow(workflowId);

            // Uses the backward-compatible ten-argument constructor.
            TaskExecutionData task = new TaskExecutionData(
                    taskId,
                    workflowId,
                    "normal-task",
                    "PENDING",
                    null,
                    null,
                    null,
                    null,
                    null,
                    0
            );

            taskRepository.save(task);

            TaskExecutionData saved =
                    taskRepository.findById(taskId).orElseThrow();

            assertNull(saved.nextRetryAt());

        } finally {
            deleteWorkflowExecution(workflowId);
        }
    }

    @Test
    void shouldRetrieveNextRetryAtUsingFindByIdForUpdate()
            throws Exception {

        UUID workflowId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();

        Instant retryAt = Instant.now()
                .plusSeconds(45)
                .truncatedTo(ChronoUnit.MICROS);

        try {
            createWorkflow(workflowId);

            TaskExecutionData task = new TaskExecutionData(
                    taskId,
                    workflowId,
                    "locked-retry-task",
                    "READY",
                    null,
                    null,
                    null,
                    null,
                    "Temporary failure",
                    0,
                    retryAt
            );

            taskRepository.save(task);

            try (Connection connection =
                         connectionFactory.getConnection()) {

                connection.setAutoCommit(false);

                try {
                    TaskExecutionData lockedTask =
                            taskRepository.findByIdForUpdate(
                                    connection,
                                    taskId
                            ).orElseThrow();

                    assertEquals(retryAt, lockedTask.nextRetryAt());
                    assertEquals("READY", lockedTask.status());

                    connection.rollback();

                } catch (Exception exception) {
                    connection.rollback();
                    throw exception;
                }
            }

        } finally {
            deleteWorkflowExecution(workflowId);
        }
    }

    @Test
    void shouldReturnEmptyForUnknownTask() throws Exception {

        assertTrue(
                taskRepository.findById(UUID.randomUUID()).isEmpty()
        );
    }

    private void createWorkflow(UUID workflowExecutionId)
            throws Exception {

        WorkflowExecutionData workflow = new WorkflowExecutionData(
                workflowExecutionId,
                "retry-test-workflow",
                "CREATED",
                "{\"tasks\":[]}",
                Instant.now(),
                null,
                null,
                0,
                0
        );

        workflowRepository.save(workflow);
    }

    private void deleteWorkflowExecution(UUID workflowExecutionId)
            throws Exception {

        String sql = """
                DELETE FROM workflow_executions
                WHERE id = ?
                """;

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(sql)) {

            statement.setObject(1, workflowExecutionId);
            statement.executeUpdate();
        }
    }
}
