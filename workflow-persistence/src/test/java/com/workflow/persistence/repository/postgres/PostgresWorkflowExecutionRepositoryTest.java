
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.WorkflowExecutionData;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PostgresWorkflowExecutionRepositoryTest {

    private final DatabaseConnectionFactory connectionFactory =
            new DatabaseConnectionFactory(
                    DatabaseConfig.fromEnvironment()
            );

    private final PostgresWorkflowExecutionRepository repository =
            new PostgresWorkflowExecutionRepository(connectionFactory);


   @AfterEach
    void tearDown() {
    connectionFactory.close();
    }
    
    @Test
    void shouldSaveFindAndUpdateWorkflowExecution() throws Exception {

        UUID executionId = UUID.randomUUID();

        Instant createdAt = Instant.now();

        WorkflowExecutionData initial = new WorkflowExecutionData(
                executionId,
                "test-workflow",
                "CREATED",
                "{\"tasks\":[]}",
                createdAt,
                null,
                null,
                0,
                0
        );

        try {
            // 1. Save
            repository.save(initial);

            // 2. Retrieve
            Optional<WorkflowExecutionData> retrieved =
                    repository.findById(executionId);

            assertTrue(retrieved.isPresent());

            WorkflowExecutionData saved = retrieved.get();

            assertEquals(executionId, saved.id());
            assertEquals("test-workflow", saved.workflowId());
            assertEquals("CREATED", saved.status());
            assertEquals(0, saved.version());

            // 3. Update using expected version 0
            Instant startedAt = Instant.now();

            WorkflowExecutionData updated = new WorkflowExecutionData(
                    executionId,
                    "test-workflow",
                    "RUNNING",
                    "{\"tasks\":[]}",
                    createdAt,
                    startedAt,
                    null,
                    2,
                    0
            );

            boolean firstUpdate = repository.update(updated, 0);

            assertTrue(firstUpdate);

            // 4. Verify updated state and incremented version
            WorkflowExecutionData afterUpdate =
                    repository.findById(executionId).orElseThrow();

            assertEquals("RUNNING", afterUpdate.status());
            assertEquals(2, afterUpdate.maxObservedConcurrency());
            assertEquals(1, afterUpdate.version());

            // 5. Stale update must fail
            boolean staleUpdate = repository.update(updated, 0);

            assertFalse(staleUpdate);

            // 6. Verify version remains unchanged
            WorkflowExecutionData finalState =
                    repository.findById(executionId).orElseThrow();

            assertEquals(1, finalState.version());

        } finally {
            deleteExecution(executionId);
        }
    }

    @Test
    void shouldReturnEmptyWhenExecutionDoesNotExist() throws Exception {

        UUID unknownId = UUID.randomUUID();

        Optional<WorkflowExecutionData> result =
                repository.findById(unknownId);

        assertTrue(result.isEmpty());
    }

    private void deleteExecution(UUID executionId) throws Exception {

        String sql = """
                DELETE FROM workflow_executions
                WHERE id = ?
                """;

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(sql)) {

            statement.setObject(1, executionId);
            statement.executeUpdate();
        }
    }
}
