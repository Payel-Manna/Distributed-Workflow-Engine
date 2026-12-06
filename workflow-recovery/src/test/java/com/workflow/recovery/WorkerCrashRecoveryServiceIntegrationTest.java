package com.workflow.recovery;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerMapper;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.persistence.service.WorkerLeaseService;

import com.workflow.worker.model.Worker;
import com.workflow.worker.model.WorkerLease;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerCrashRecoveryServiceIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;

    private PostgresWorkflowExecutionRepository workflowRepository;
    private PostgresTaskExecutionRepository taskRepository;
    private PostgresTaskAttemptRepository attemptRepository;
    private PostgresWorkerLeaseRepository leaseRepository;
    private PostgresWorkerRepository workerRepository;

    private WorkerLeaseService leaseService;
    private WorkerCrashRecoveryService recoveryService;

    private UUID workflowExecutionId;
    private UUID workerId;

    @BeforeEach
    void setUp() {

        DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        attemptRepository =
                new PostgresTaskAttemptRepository(connectionFactory);

        leaseRepository =
                new PostgresWorkerLeaseRepository(connectionFactory);

        workerRepository =
                new PostgresWorkerRepository(connectionFactory);

        leaseService = new WorkerLeaseService(
                leaseRepository,
                workerRepository,
                taskRepository,
                connectionFactory
        );

        WorkflowDefinitionSerializer serializer =
                new WorkflowDefinitionSerializer(new ObjectMapper());

        recoveryService = new WorkerCrashRecoveryService(
                connectionFactory,
                leaseRepository,
                taskRepository,
                attemptRepository,
                workflowRepository,
                serializer
        );

        workflowExecutionId = UUID.randomUUID();
    }

    @AfterEach
    void cleanUp() throws SQLException {

        if (workflowExecutionId != null) {
            try (Connection connection =
                         connectionFactory.getConnection();
                 PreparedStatement statement =
                         connection.prepareStatement(
                                 "DELETE FROM workflow_executions WHERE id = ?"
                         )) {

                statement.setObject(1, workflowExecutionId);
                statement.executeUpdate();
            }
        }

        if (workerId != null) {
            try (Connection connection =
                         connectionFactory.getConnection();
                 PreparedStatement statement =
                         connection.prepareStatement(
                                 "DELETE FROM workers WHERE id = ?"
                         )) {

                statement.setObject(1, workerId);
                statement.executeUpdate();
            }
        }
    }

    // --------------------------------------------------
    // TEST 1: Retry when attempts remain
    // --------------------------------------------------

    @Test
    void shouldRetryTaskWhenAttemptsRemain() throws Exception {

        Fixture fixture = createRunningTaskFixture(
                3,
                1
        );

        Instant recoveryTime = fixture.now().plusSeconds(6);

        WorkerCrashRecoveryService.RecoverySummary summary =
                recoveryService.recoverExpiredLeases(recoveryTime);

        assertEquals(1, summary.discoveredLeases());
        assertEquals(1, summary.recoveredLeases());
        assertEquals(1, summary.retriedTasks());
        assertEquals(0, summary.failedTasks());
        assertEquals(0, summary.skippedLeases());

        // Verify task was reset to READY.
        TaskExecutionData task = taskRepository
                .findById(fixture.taskExecutionId())
                .orElseThrow();

        assertEquals("READY", task.status());
        assertNull(task.startedAt());
        assertNull(task.completedAt());
        assertNotNull(task.nextRetryAt());

        assertEquals(
                recoveryTime.plusMillis(1000),
                task.nextRetryAt()
        );

        // Verify abandoned attempt was marked FAILED.
        List<TaskAttemptData> attempts =
                attemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                );

        assertEquals(1, attempts.size());
        assertEquals("FAILED", attempts.get(0).status());
        assertNotNull(attempts.get(0).completedAt());
        assertEquals(
                "Worker lease expired before task completion",
                attempts.get(0).errorMessage()
        );

        // Verify expired lease.
        WorkerLeaseDataAssertions.assertExpired(
                leaseRepository,
                fixture.leaseId()
        );
    }

    // --------------------------------------------------
    // TEST 2: Fail task when retries are exhausted
    // --------------------------------------------------

    @Test
    void shouldFailTaskWhenRetriesAreExhausted() throws Exception {

        Fixture fixture = createRunningTaskFixture(
                2,
                2
        );

        Instant recoveryTime = fixture.now().plusSeconds(6);

        WorkerCrashRecoveryService.RecoverySummary summary =
                recoveryService.recoverExpiredLeases(recoveryTime);

        assertEquals(1, summary.discoveredLeases());
        assertEquals(1, summary.recoveredLeases());
        assertEquals(0, summary.retriedTasks());
        assertEquals(1, summary.failedTasks());
        assertEquals(0, summary.skippedLeases());

        // Verify task is terminal.
        TaskExecutionData task = taskRepository
                .findById(fixture.taskExecutionId())
                .orElseThrow();

        assertEquals("FAILED", task.status());
        assertNotNull(task.completedAt());
        assertNull(task.nextRetryAt());
        assertEquals(
                "Worker lease expired before task completion",
                task.failureMessage()
        );

        // Verify attempt is terminal.
        List<TaskAttemptData> attempts =
                attemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                );

        assertEquals(1, attempts.size());
        assertEquals("FAILED", attempts.get(0).status());

        // Verify lease is expired.
        WorkerLeaseDataAssertions.assertExpired(
                leaseRepository,
                fixture.leaseId()
        );
    }

    // --------------------------------------------------
    // TEST 3: Recovery must be idempotent
    // --------------------------------------------------

    @Test
    void shouldNotRecoverSameLeaseTwice() throws Exception {

        Fixture fixture = createRunningTaskFixture(
                3,
                1
        );

        Instant recoveryTime = fixture.now().plusSeconds(6);

        WorkerCrashRecoveryService.RecoverySummary first =
                recoveryService.recoverExpiredLeases(recoveryTime);

        WorkerCrashRecoveryService.RecoverySummary second =
                recoveryService.recoverExpiredLeases(recoveryTime);

        assertEquals(1, first.recoveredLeases());

        assertEquals(0, second.discoveredLeases());
        assertEquals(0, second.recoveredLeases());

        TaskExecutionData task = taskRepository
                .findById(fixture.taskExecutionId())
                .orElseThrow();

        assertEquals("READY", task.status());

        List<TaskAttemptData> attempts =
                attemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                );

        assertEquals(1, attempts.size());
        assertEquals("FAILED", attempts.get(0).status());
    }

    // --------------------------------------------------
    // TEST FIXTURE
    // --------------------------------------------------

    private Fixture createRunningTaskFixture(
            int maxAttempts,
            int currentAttemptNumber
    ) throws Exception {

        Instant now = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        String workflowId =
                "crash-recovery-" + UUID.randomUUID();

        String taskId = "process-payment";

        UUID taskExecutionId = UUID.randomUUID();

        RetryPolicy retryPolicy =
                RetryPolicy.exponentialBackoff(
                        maxAttempts,
                        1000,
                        2.0,
                        10000
                );

        TaskDefinition taskDefinition = new TaskDefinition(
                taskId,
                List.of(),
                retryPolicy
        );

        WorkflowDefinition definition =
                new WorkflowDefinition(
                        workflowId,
                        List.of(taskDefinition)
                );

        WorkflowDefinitionSerializer serializer =
                new WorkflowDefinitionSerializer(new ObjectMapper());

        String definitionJson = serializer.serialize(definition);

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        workflowId,
                        "RUNNING",
                        definitionJson,
                        now,
                        now,
                        null,
                        1,
                        0
                );

        workflowRepository.save(workflow);

        Instant attemptStartedAt = now.plusSeconds(1);

        TaskExecutionData task = new TaskExecutionData(
                taskExecutionId,
                workflowExecutionId,
                taskId,
                "RUNNING",
                attemptStartedAt,
                null,
                null,
                "{}",
                null,
                0,
                null
        );

        taskRepository.save(task);

        Worker worker = Worker.register(
                "recovery-worker-" + UUID.randomUUID(),
                "localhost",
                now
        );

        workerRepository.save(WorkerMapper.toData(worker));

        workerId = worker.id();

        WorkerLease lease = leaseService.acquire(
                taskExecutionId,
                workerId,
                now,
                Duration.ofSeconds(5)
        );

        TaskAttemptData attempt = new TaskAttemptData(
                UUID.randomUUID(),
                taskExecutionId,
                currentAttemptNumber,
                "RUNNING",
                workerId.toString(),
                attemptStartedAt,
                null,
                null,
                null
        );

        attemptRepository.save(attempt);

        return new Fixture(
                taskExecutionId,
                lease.id(),
                now
        );
    }

    private record Fixture(
            UUID taskExecutionId,
            UUID leaseId,
            Instant now
    ) {
    }

    private static final class WorkerLeaseDataAssertions {

        private static void assertExpired(
                PostgresWorkerLeaseRepository repository,
                UUID leaseId
        ) throws SQLException {

            var lease = repository.findById(leaseId)
                    .orElseThrow();

            assertEquals("EXPIRED", lease.status());
            assertEquals(1, lease.version());
        }
    }
}
