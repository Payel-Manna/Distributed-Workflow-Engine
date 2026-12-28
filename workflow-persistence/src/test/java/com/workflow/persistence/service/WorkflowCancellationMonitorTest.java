
package com.workflow.persistence.service;

import com.workflow.core.execution.TaskCancellationToken;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.WorkflowExecutionRepository;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowCancellationMonitorTest {

    @Test
    void shouldCancelTokenWhenWorkflowDeadlineExpires()
            throws Exception {

        Instant now = Instant.now();
        Instant deadline = now.plusMillis(500);

        WorkflowExecutionData workflow =
                createWorkflow("RUNNING", now, deadline);

        WorkflowExecutionRepository repository =
                new TestWorkflowRepository(workflow);

        TaskCancellationToken token =
                new TaskCancellationToken();

        try (WorkflowCancellationMonitor.Session ignored =
                     new WorkflowCancellationMonitor(repository)
                             .start(workflow.id(), token)) {

            assertFalse(token.isCancellationRequested());

            long timeout = System.currentTimeMillis() + 3000;

            while (!token.isCancellationRequested()
                    && System.currentTimeMillis() < timeout) {
                Thread.sleep(25);
            }

            assertTrue(token.isCancellationRequested());
            assertEquals(
                    "Workflow deadline exceeded",
                    token.cancellationReason()
            );
        }
    }

    @Test
    void shouldCancelTokenWhenWorkflowStatusIsCancelling()
            throws Exception {

        Instant now = Instant.now();

        WorkflowExecutionData workflow =
                createWorkflow("CANCELLING", now, null);

        WorkflowExecutionRepository repository =
                new TestWorkflowRepository(workflow);

        TaskCancellationToken token =
                new TaskCancellationToken();

        try (WorkflowCancellationMonitor.Session ignored =
                     new WorkflowCancellationMonitor(repository)
                             .start(workflow.id(), token)) {

            long timeout = System.currentTimeMillis() + 2000;

            while (!token.isCancellationRequested()
                    && System.currentTimeMillis() < timeout) {
                Thread.sleep(25);
            }

            assertTrue(token.isCancellationRequested());
            assertEquals(
                    "Workflow cancellation requested",
                    token.cancellationReason()
            );
        }
    }

    private static WorkflowExecutionData createWorkflow(
            String status,
            Instant createdAt,
            Instant deadlineAt
    ) {

        return new WorkflowExecutionData(
                UUID.randomUUID(),
                "monitor-test-" + UUID.randomUUID(),
                status,
                "{}",
                createdAt,
                createdAt,
                null,
                deadlineAt,
                0,
                0,
                null,
                null
        );
    }

    private static final class TestWorkflowRepository
            implements WorkflowExecutionRepository {

        private final WorkflowExecutionData workflow;

        private TestWorkflowRepository(
                WorkflowExecutionData workflow
        ) {
            this.workflow = workflow;
        }

        @Override
        public Optional<WorkflowExecutionData> findById(UUID id) {
            return workflow.id().equals(id)
                    ? Optional.of(workflow)
                    : Optional.empty();
        }

        @Override
        public void save(WorkflowExecutionData execution) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<WorkflowExecutionData> findByIdForUpdate(
                Connection connection,
                UUID id
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean update(
                WorkflowExecutionData execution,
                long expectedVersion
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean update(
                Connection connection,
                WorkflowExecutionData execution,
                long expectedVersion
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean insertIfAbsent(
                Connection connection,
                WorkflowExecutionData execution
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<WorkflowExecutionData> findByIdempotencyKey(
                Connection connection,
                String idempotencyKey
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<WorkflowExecutionData> findExpiredActiveWorkflows(
                Instant now,
                int limit
        ) {
            throw new UnsupportedOperationException();
        }
    }
}
