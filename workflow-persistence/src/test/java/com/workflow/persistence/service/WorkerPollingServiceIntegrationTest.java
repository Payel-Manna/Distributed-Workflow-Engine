
package com.workflow.persistence.service;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerMapper;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskAttemptRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.repository.WorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.worker.model.Worker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerPollingServiceIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;

    private TaskExecutionRepository taskExecutionRepository;
    private TaskAttemptRepository taskAttemptRepository;
    private WorkerRepository workerRepository;

    private WorkerLeaseService workerLeaseService;
    private WorkerPollingService workerPollingService;

    private final Set<UUID> createdWorkflowIds =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    private final Set<UUID> createdWorkerIds =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    private static final Duration LEASE_DURATION =
            Duration.ofSeconds(30);

    @BeforeEach
    void setUp() throws SQLException {

        DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        taskExecutionRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        taskAttemptRepository =
                new PostgresTaskAttemptRepository(connectionFactory);

        workerRepository =
                new PostgresWorkerRepository(connectionFactory);

        WorkerLeaseRepository workerLeaseRepository =
                new PostgresWorkerLeaseRepository(connectionFactory);

        workerLeaseService = new WorkerLeaseService(
                workerLeaseRepository,
                workerRepository,
                taskExecutionRepository,
                connectionFactory
        );

        TaskClaimService taskClaimService = new TaskClaimService(
                connectionFactory,
                taskExecutionRepository,
                taskAttemptRepository,
                workerLeaseService
        );

        workerPollingService =
                new WorkerPollingService(taskClaimService);
    }


//         IntegrationTestCleanup.deleteFixtures(
//                 connectionFactory,
//                 createdWorkflowIds,
//                 createdWorkerIds
//         );
//     }
@AfterEach
void cleanUp() throws Exception {
    try {
        IntegrationTestCleanup.deleteFixtures(
                connectionFactory,
                createdWorkflowIds,
                createdWorkerIds
        );
    } finally {
        if (connectionFactory != null) {
            connectionFactory.close();
        }
    }
}

    @Test
    void shouldReturnClaimWhenReadyTaskExists()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        UUID workerId = createWorker(now);

        TaskExecutionData task = createTask(
                workerId,
                "READY",
                null,
                now
        );

        Optional<TaskClaim> result =
                workerPollingService.pollOnce(
                        workerId,
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isPresent());

        TaskClaim claim = result.orElseThrow();

        assertEquals(task.id(), claim.taskExecution().id());
        assertEquals("RUNNING", claim.taskExecution().status());

        TaskExecutionData persistedTask =
                taskExecutionRepository.findById(task.id())
                        .orElseThrow();

        assertEquals("RUNNING", persistedTask.status());

        var lease =
                workerLeaseService.findActiveByTaskExecutionId(task.id());

        assertTrue(lease.isPresent());
        assertEquals(workerId, lease.orElseThrow().workerId());

        var attempts =
                taskAttemptRepository.findByTaskExecutionId(task.id());

        assertEquals(1, attempts.size());
        assertEquals("RUNNING", attempts.get(0).status());
    }

    @Test
    void shouldReturnEmptyWhenNoEligibleTaskExists()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        UUID workerId = createWorker(now);

        TaskExecutionData task = createTask(
                workerId,
                "PENDING",
                null,
                now
        );

        Optional<TaskClaim> result =
                workerPollingService.pollOnce(
                        workerId,
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isEmpty());

        TaskExecutionData persistedTask =
                taskExecutionRepository.findById(task.id())
                        .orElseThrow();

        assertEquals("PENDING", persistedTask.status());

        assertTrue(
                taskAttemptRepository.findByTaskExecutionId(task.id())
                        .isEmpty()
        );

        assertTrue(
                workerLeaseService.findActiveByTaskExecutionId(task.id())
                        .isEmpty()
        );
    }

    @Test
    void shouldNotPollTaskBeforeRetryDeadline()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        UUID workerId = createWorker(now);

        Instant retryDeadline = now.plusSeconds(60);

        TaskExecutionData task = createTask(
                workerId,
                "READY",
                retryDeadline,
                now
        );

        Optional<TaskClaim> result =
                workerPollingService.pollOnce(
                        workerId,
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isEmpty());

        TaskExecutionData persistedTask =
                taskExecutionRepository.findById(task.id())
                        .orElseThrow();

        assertEquals("READY", persistedTask.status());
        assertEquals(retryDeadline, persistedTask.nextRetryAt());

        assertTrue(
                taskAttemptRepository.findByTaskExecutionId(task.id())
                        .isEmpty()
        );

        assertTrue(
                workerLeaseService.findActiveByTaskExecutionId(task.id())
                        .isEmpty()
        );
    }

    @Test
    void shouldClaimDifferentTasksOnSubsequentPollingCycles()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        UUID workerId = createWorker(now);

        TaskExecutionData firstTask = createTask(
                workerId,
                "READY",
                null,
                now
        );

        TaskExecutionData secondTask = createTask(
                workerId,
                "READY",
                null,
                now
        );

        Optional<TaskClaim> firstResult =
                workerPollingService.pollOnce(
                        workerId,
                        now,
                        LEASE_DURATION
                );

        Optional<TaskClaim> secondResult =
                workerPollingService.pollOnce(
                        workerId,
                        now,
                        LEASE_DURATION
                );

        assertTrue(firstResult.isPresent());
        assertTrue(secondResult.isPresent());

        UUID firstClaimedTaskId =
                firstResult.orElseThrow().taskExecution().id();

        UUID secondClaimedTaskId =
                secondResult.orElseThrow().taskExecution().id();

        assertNotEquals(firstClaimedTaskId, secondClaimedTaskId);

        Set<UUID> expectedTaskIds = Set.of(
                firstTask.id(),
                secondTask.id()
        );

        assertEquals(
                expectedTaskIds,
                Set.of(firstClaimedTaskId, secondClaimedTaskId)
        );

        assertEquals(
                1,
                taskAttemptRepository.findByTaskExecutionId(
                        firstClaimedTaskId
                ).size()
        );

        assertEquals(
                1,
                taskAttemptRepository.findByTaskExecutionId(
                        secondClaimedTaskId
                ).size()
        );

        assertEquals(
                "RUNNING",
                taskExecutionRepository.findById(firstClaimedTaskId)
                        .orElseThrow().status()
        );

        assertEquals(
                "RUNNING",
                taskExecutionRepository.findById(secondClaimedTaskId)
                        .orElseThrow().status()
        );
    }

    private UUID createWorker(Instant now) throws SQLException {

        Worker worker = Worker.register(
                "polling-test-worker-" + UUID.randomUUID(),
                "localhost",
                now
        );

        workerRepository.save(WorkerMapper.toData(worker));

        createdWorkerIds.add(worker.id());

        return worker.id();
    }

    private TaskExecutionData createTask(
            UUID workerId,
            String status,
            Instant nextRetryAt,
            Instant now
    ) throws SQLException {

        UUID workflowExecutionId = UUID.randomUUID();

        createdWorkflowIds.add(workflowExecutionId);

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        "polling-test-workflow-" + UUID.randomUUID(),
                        "RUNNING",
                        "{}",
                        now,
                        now,
                        null,
                        0,
                        0
                );

        new PostgresWorkflowExecutionRepository(connectionFactory)
                .save(workflow);

        TaskExecutionData task = new TaskExecutionData(
                UUID.randomUUID(),
                workflowExecutionId,
                "task-" + UUID.randomUUID(),
                status,
                null,
                null,
                null,
                "{}",
                null,
                0,
                nextRetryAt
        );

        taskExecutionRepository.save(task);

        return task;
    }
}
