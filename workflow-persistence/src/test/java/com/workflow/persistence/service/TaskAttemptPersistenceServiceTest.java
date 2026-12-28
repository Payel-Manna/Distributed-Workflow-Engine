
package com.workflow.persistence.service;

import com.workflow.core.state.AttemptStatus;
import com.workflow.core.state.TaskAttempt;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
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

class TaskAttemptPersistenceServiceTest {

    private DatabaseConnectionFactory connectionFactory;

    private PostgresWorkflowExecutionRepository workflowRepository;
    private PostgresTaskExecutionRepository taskRepository;
    private PostgresTaskAttemptRepository attemptRepository;

    private TaskAttemptPersistenceService attemptService;

    private UUID workflowExecutionId;
    private UUID taskExecutionId;

    @BeforeEach
    void setUp() throws SQLException {

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        attemptRepository =
                new PostgresTaskAttemptRepository(connectionFactory);

        attemptService = new TaskAttemptPersistenceService(
                attemptRepository
        );

        workflowExecutionId = UUID.randomUUID();
        taskExecutionId = UUID.randomUUID();

        // Create parent workflow first.
        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        "attempt-integration-test",
                        "RUNNING",
                        "{\"tasks\":[]}",
                        Instant.now(),
                        Instant.now(),
                        null,
                        1,
                        0
                );

        workflowRepository.save(workflow);

        // Create task execution.
        TaskExecutionData task = new TaskExecutionData(
                taskExecutionId,
                workflowExecutionId,
                "payment-processing",
                "RUNNING",
                Instant.now(),
                null,
                null,
                null,
                null,
                0
        );

        taskRepository.save(task);
    }

    @AfterEach
    void cleanUp() throws SQLException {

        if (workflowExecutionId == null) {
            return;
        }

        // Foreign-key cascade removes tasks and attempts.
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
    void shouldPersistFailedAndSuccessfulAttempts() throws SQLException {

        // Attempt 1: start.
        TaskAttemptHandle firstAttempt =
                attemptService.startAttempt(
                        taskExecutionId,
                        "worker-1",
                        1
                );

        // Attempt 1: fail.
        attemptService.failAttempt(
                firstAttempt,
                "Temporary payment gateway failure"
        );

        // Attempt 2: start.
        TaskAttemptHandle secondAttempt =
                attemptService.startAttempt(
                        taskExecutionId,
                        "worker-1",
                        2
                );

        // Attempt 2: succeed.
        attemptService.completeAttempt(secondAttempt);

        // Retrieve persisted attempt history.
        List<TaskAttempt> attempts =
                attemptService.findByTaskExecutionId(taskExecutionId);

        assertEquals(2, attempts.size());

        TaskAttempt first = attempts.get(0);
        TaskAttempt second = attempts.get(1);

        // Verify attempt numbering.
        assertEquals(1, first.attemptNumber());
        assertEquals(2, second.attemptNumber());

        // Verify lifecycle statuses.
        assertEquals(AttemptStatus.FAILED, first.status());
        assertEquals(AttemptStatus.COMPLETED, second.status());

        // Verify failure information.
        assertEquals(
                "Temporary payment gateway failure",
                first.errorMessage()
        );

        // Both attempts should have completion timestamps.
        assertNotNull(first.completedAt());
        assertNotNull(second.completedAt());

        // Verify stable attempt IDs.
        assertNotEquals(firstAttempt.id(), secondAttempt.id());
    }

    @Test
    void shouldPersistRunningAttemptBeforeCompletion() throws SQLException {

        TaskAttemptHandle handle =
                attemptService.startAttempt(
                        taskExecutionId,
                        "worker-2",
                        1
                );

        List<TaskAttempt> attempts =
                attemptService.findByTaskExecutionId(taskExecutionId);

        assertEquals(1, attempts.size());

        TaskAttempt persisted = attempts.get(0);

        assertEquals(1, persisted.attemptNumber());
        assertEquals(AttemptStatus.RUNNING, persisted.status());
        assertNull(persisted.completedAt());

        attemptService.completeAttempt(handle);

        TaskAttempt completed =
                attemptService.findByAttemptNumber(
                        taskExecutionId,
                        1
                ).orElseThrow();

        assertEquals(AttemptStatus.COMPLETED, completed.status());
        assertNotNull(completed.completedAt());
    }
}
