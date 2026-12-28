
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskAttemptData;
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

class PostgresTaskAttemptRepositoryTest {

    private final DatabaseConnectionFactory connectionFactory =
            new DatabaseConnectionFactory(
                    DatabaseConfig.fromEnvironment()
            );

    private final PostgresWorkflowExecutionRepository workflowRepository =
            new PostgresWorkflowExecutionRepository(connectionFactory);

    private final PostgresTaskExecutionRepository taskRepository =
            new PostgresTaskExecutionRepository(connectionFactory);

    private final PostgresTaskAttemptRepository attemptRepository =
            new PostgresTaskAttemptRepository(connectionFactory);

   
   @AfterEach
void tearDown() {
    connectionFactory.close();
}
    @Test
    void shouldSaveAndRetrieveTaskAttempts() throws Exception {

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        UUID firstAttemptId = UUID.randomUUID();
        UUID secondAttemptId = UUID.randomUUID();

        Instant now = Instant.now();

        try {
            createWorkflow(workflowExecutionId, now);
            createTask(taskExecutionId, workflowExecutionId);

            TaskAttemptData firstAttempt = new TaskAttemptData(
                    firstAttemptId,
                    taskExecutionId,
                    1,
                    "FAILED",
                    "worker-1",
                    now,
                    now.plusMillis(100),
                    100L,
                    "Connection timeout"
            );

            TaskAttemptData secondAttempt = new TaskAttemptData(
                    secondAttemptId,
                    taskExecutionId,
                    2,
                    "COMPLETED",
                    "worker-2",
                    now.plusMillis(200),
                    now.plusMillis(350),
                    150L,
                    null
            );

            // Save both attempts.
            attemptRepository.save(firstAttempt);
            attemptRepository.save(secondAttempt);

            // Retrieve first attempt by ID.
            TaskAttemptData savedFirst =
                    attemptRepository.findById(firstAttemptId)
                            .orElseThrow();

            assertEquals(1, savedFirst.attemptNumber());
            assertEquals("FAILED", savedFirst.status());
            assertEquals("worker-1", savedFirst.workerId());
            assertEquals("Connection timeout", savedFirst.errorMessage());
            assertEquals(100L, savedFirst.durationMillis());

            // Retrieve second attempt by ID.
            TaskAttemptData savedSecond =
                    attemptRepository.findById(secondAttemptId)
                            .orElseThrow();

            assertEquals(2, savedSecond.attemptNumber());
            assertEquals("COMPLETED", savedSecond.status());
            assertEquals("worker-2", savedSecond.workerId());
            assertNull(savedSecond.errorMessage());
            assertEquals(150L, savedSecond.durationMillis());

            // Retrieve all attempts for the task.
            List<TaskAttemptData> attempts =
                    attemptRepository.findByTaskExecutionId(
                            taskExecutionId
                    );

            assertEquals(2, attempts.size());

            // Verify ascending attempt-number order.
            assertEquals(1, attempts.get(0).attemptNumber());
            assertEquals(2, attempts.get(1).attemptNumber());

            // Retrieve a specific attempt by attempt number.
            TaskAttemptData secondByNumber =
                    attemptRepository
                            .findByTaskExecutionIdAndAttemptNumber(
                                    taskExecutionId,
                                    2
                            )
                            .orElseThrow();

            assertEquals(secondAttemptId, secondByNumber.id());
            assertEquals("COMPLETED", secondByNumber.status());

        } finally {
            deleteWorkflowExecution(workflowExecutionId);
        }
    }

    @Test
    void shouldRejectDuplicateAttemptNumber() throws Exception {

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        Instant now = Instant.now();

        try {
            createWorkflow(workflowExecutionId, now);
            createTask(taskExecutionId, workflowExecutionId);

            TaskAttemptData firstAttempt = new TaskAttemptData(
                    UUID.randomUUID(),
                    taskExecutionId,
                    1,
                    "FAILED",
                    "worker-1",
                    now,
                    now.plusMillis(100),
                    100L,
                    "Temporary failure"
            );

            TaskAttemptData duplicateAttempt = new TaskAttemptData(
                    UUID.randomUUID(),
                    taskExecutionId,
                    1,
                    "COMPLETED",
                    "worker-2",
                    now.plusMillis(200),
                    now.plusMillis(300),
                    100L,
                    null
            );

            attemptRepository.save(firstAttempt);

            // The database unique constraint must reject this insert.
            assertThrows(
                    SQLException.class,
                    () -> attemptRepository.save(duplicateAttempt)
            );

        } finally {
            deleteWorkflowExecution(workflowExecutionId);
        }
    }

    @Test
    void shouldReturnEmptyForUnknownAttempt() throws Exception {

        assertTrue(
                attemptRepository.findById(UUID.randomUUID()).isEmpty()
        );
    }

    @Test
    void shouldReturnEmptyForUnknownAttemptNumber() throws Exception {

        assertTrue(
                attemptRepository
                        .findByTaskExecutionIdAndAttemptNumber(
                                UUID.randomUUID(),
                                1
                        )
                        .isEmpty()
        );
    }

    private void createWorkflow(UUID workflowExecutionId, Instant createdAt)
            throws Exception {

        WorkflowExecutionData workflow = new WorkflowExecutionData(
                workflowExecutionId,
                "attempt-test-workflow",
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

    private void createTask(
            UUID taskExecutionId,
            UUID workflowExecutionId
    ) {

        TaskExecutionData task = new TaskExecutionData(
                taskExecutionId,
                workflowExecutionId,
                "task-1",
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
