
package com.workflow.persistence.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.execution.TaskContext;
import com.workflow.core.execution.TaskHandler;
import com.workflow.core.execution.TaskResult;
import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerMapper;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskDependencyData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskAttemptRepository;
import com.workflow.persistence.repository.TaskDependencyRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.repository.WorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.worker.model.Worker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.PreparedStatement;
import java.sql.SQLException;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class WorkerTaskExecutorIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;

    private WorkflowExecutionRepository workflowRepository;
    private TaskExecutionRepository taskRepository;
    private TaskDependencyRepository dependencyRepository;
    private TaskAttemptRepository attemptRepository;
    private WorkerLeaseRepository leaseRepository;
    private WorkerRepository workerRepository;

    private WorkerLeaseService workerLeaseService;
    private TaskClaimService taskClaimService;
    private WorkerTaskExecutor workerTaskExecutor;

    private final ObjectMapper objectMapper = new ObjectMapper();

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

        workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        dependencyRepository =
                new PostgresTaskDependencyRepository(connectionFactory);

        attemptRepository =
                new PostgresTaskAttemptRepository(connectionFactory);

        leaseRepository =
                new PostgresWorkerLeaseRepository(connectionFactory);

        workerRepository =
                new PostgresWorkerRepository(connectionFactory);

        workerLeaseService = new WorkerLeaseService(
                leaseRepository,
                workerRepository,
                taskRepository,
                connectionFactory
        );

        taskClaimService = new TaskClaimService(
                connectionFactory,
                taskRepository,
                attemptRepository,
                workerLeaseService
        );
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
    void shouldExecuteTaskSuccessfullyAndReleaseLease()
            throws SQLException {

        Instant now = now();

        Fixture fixture = createSingleTaskFixture(
                "READY",
                RetryPolicy.noRetries(),
                now
        );

        TaskClaim claim = claimTask(fixture, now, LEASE_DURATION);

        workerTaskExecutor = createExecutor(
                Map.of(
                        fixture.taskId(),
                        context -> TaskResult.of(
                                Map.of("message", "hello")
                        )
                )
        );

        TaskExecutionData result = workerTaskExecutor.execute(
                claim,
                now.plusSeconds(1)
        );

        assertEquals("COMPLETED", result.status());

        TaskExecutionData persistedTask =
                taskRepository.findById(fixture.taskExecutionId())
                        .orElseThrow();

        assertEquals("COMPLETED", persistedTask.status());
        assertNotNull(persistedTask.completedAt());
        try {
    assertEquals(
            Map.of("message", "hello"),
            objectMapper.readValue(
                    persistedTask.outputJson(),
                    new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {}
            )
    );
} catch (com.fasterxml.jackson.core.JsonProcessingException exception) {
    fail("Persisted task output contains invalid JSON", exception);
}

        List<TaskAttemptData> attempts =
                attemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                );

        assertEquals(1, attempts.size());
        assertEquals("COMPLETED", attempts.get(0).status());
        assertNotNull(attempts.get(0).completedAt());

        var persistedLease =
                leaseRepository.findById(claim.lease().id())
                        .orElseThrow();

        assertEquals("RELEASED", persistedLease.status());
    }


      
@Test
void shouldRenewLeaseWhileLongRunningTaskExecutes()
        throws SQLException, InterruptedException {

    Instant fixtureTime = now();

Duration shortLeaseDuration = Duration.ofMillis(1500);

Fixture fixture = createSingleTaskFixture(
        "READY",
        RetryPolicy.noRetries(),
        fixtureTime
);

// Start the lease clock only after fixture creation.
Instant claimTime = now();

TaskClaim claim = claimTask(
        fixture,
        claimTime,
        shortLeaseDuration
);

    workerTaskExecutor = createExecutor(
            Map.of(
                    fixture.taskId(),
                    context -> {
                        // Run longer than the original lease duration.
                        Thread.sleep(2200);

                        return TaskResult.of(
                                Map.of("message", "completed after renewal")
                        );
                    }
            )
    );

    TaskExecutionData result = workerTaskExecutor.execute(
            claim,
            claimTime.plusMillis(2200)
    );

    assertEquals("COMPLETED", result.status());

    TaskExecutionData persistedTask =
            taskRepository.findById(fixture.taskExecutionId())
                    .orElseThrow();

    assertEquals("COMPLETED", persistedTask.status());

    var renewedLease =
            leaseRepository.findById(claim.lease().id())
                    .orElseThrow();

    // The lease must be released after successful execution.
    assertEquals("RELEASED", renewedLease.status());

    // Initial acquisition + at least one renewal + release.
    assertTrue(
            renewedLease.version() >= 2,
            "Expected the lease version to increase due to renewal"
    );

    assertTrue(
            renewedLease.lastRenewedAt().isAfter(
                    renewedLease.acquiredAt()
            ),
            "Expected lastRenewedAt to advance beyond acquisition"
    );
}


     

@Test
void shouldNotPersistOutcomeAfterWorkerLosesLease()
        throws SQLException, InterruptedException {

    Instant now = now();

    Duration leaseDuration = Duration.ofSeconds(3);

    Fixture fixture = createSingleTaskFixture(
            "READY",
            RetryPolicy.noRetries(),
            now
    );

    TaskClaim claim = claimTask(
            fixture,
            now,
            leaseDuration
    );

    CountDownLatch handlerStarted = new CountDownLatch(1);
    CountDownLatch allowHandlerToFinish = new CountDownLatch(1);

    workerTaskExecutor = createExecutor(
            Map.of(
                    fixture.taskId(),
                    context -> {
                        handlerStarted.countDown();

                        if (!allowHandlerToFinish.await(
                                10,
                                TimeUnit.SECONDS
                        )) {
                            throw new IllegalStateException(
                                    "Test timed out waiting to finish handler"
                            );
                        }

                        return TaskResult.of(
                                Map.of("message", "stale result")
                        );
                    }
            )
    );

    AtomicReference<Throwable> executionFailure =
            new AtomicReference<>();

    Thread workerThread = new Thread(() -> {
        try {
            workerTaskExecutor.execute(
                    claim,
                    now.plusSeconds(4)
            );
        } catch (Throwable throwable) {
            executionFailure.set(throwable);
        }
    });

    workerThread.start();

    assertTrue(
            handlerStarted.await(5, TimeUnit.SECONDS),
            "Handler did not start"
    );

    // Simulate another process invalidating the worker's lease.
    workerLeaseService.expire(
            claim.lease().id(),
            claim.lease().expiresAt().plusMillis(1)
    );

    // Allow the periodic renewal task to detect the lost lease.
    Thread.sleep(1200);

    allowHandlerToFinish.countDown();

    workerThread.join(5000);

    assertFalse(
            workerThread.isAlive(),
            "Worker execution did not finish"
    );

    assertNotNull(
            executionFailure.get(),
            "Expected stale worker execution to fail"
    );

    assertInstanceOf(
            SQLException.class,
            executionFailure.get()
    );

    // The stale worker must not overwrite the task.
    TaskExecutionData persistedTask =
            taskRepository.findById(fixture.taskExecutionId())
                    .orElseThrow();

    assertEquals("RUNNING", persistedTask.status());

    // Its original attempt must also remain RUNNING.
    List<TaskAttemptData> attempts =
            attemptRepository.findByTaskExecutionId(
                    fixture.taskExecutionId()
            );

    assertEquals(1, attempts.size());
    assertEquals("RUNNING", attempts.get(0).status());

    // The lease remains expired, not released by the stale worker.
    var persistedLease =
            leaseRepository.findById(claim.lease().id())
                    .orElseThrow();

    assertEquals("EXPIRED", persistedLease.status());
}

    @Test
    void shouldReturnTaskToReadyWhenFailureIsRetryable()
            throws SQLException {

        Instant now = now();

        RetryPolicy retryPolicy =
                RetryPolicy.exponentialBackoff(
                        2,
                        1000,
                        2.0,
                        5000
                );

        Fixture fixture = createSingleTaskFixture(
                "READY",
                retryPolicy,
                now
        );
        // Give this task a non-default priority to verify retry preservation.
try (var connection = connectionFactory.getConnection();
     PreparedStatement statement = connection.prepareStatement("""
             UPDATE task_executions
             SET priority = ?
             WHERE id = ?
             """)) {

    statement.setInt(1, 7);
    statement.setObject(2, fixture.taskExecutionId());

    assertEquals(1, statement.executeUpdate());
}

        TaskClaim claim = claimTask(fixture, now, LEASE_DURATION);
        assertEquals(7, claim.taskExecution().priority());

        workerTaskExecutor = createExecutor(
                Map.of(
                        fixture.taskId(),
                        context -> {
                            throw new IllegalStateException(
                                    "Temporary service failure"
                            );
                        }
                )
        );

        Instant completionTime = now.plusSeconds(1);

        TaskExecutionData result = workerTaskExecutor.execute(
                claim,
                completionTime
        );

        assertEquals("READY", result.status());
        assertEquals(7, result.priority());

        assertEquals(
                completionTime.plusMillis(1000),
                result.nextRetryAt()
        );

        assertNull(result.startedAt());
        assertNull(result.completedAt());

        TaskExecutionData persistedRetry =
        taskRepository.findById(fixture.taskExecutionId())
                .orElseThrow();

assertEquals("READY", persistedRetry.status());
assertEquals(7, persistedRetry.priority());


        List<TaskAttemptData> attempts =
                attemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                );

        assertEquals(1, attempts.size());
        assertEquals("FAILED", attempts.get(0).status());

        assertTrue(
                attempts.get(0).errorMessage()
                        .contains("Temporary service failure")
        );

        var persistedLease =
                leaseRepository.findById(claim.lease().id())
                        .orElseThrow();

        assertEquals("RELEASED", persistedLease.status());

        // Claim again after the retry deadline.
Instant retryClaimTime =
        result.nextRetryAt().plusMillis(1);

TaskClaim retryClaim = claimTask(
        fixture,
        retryClaimTime,
        LEASE_DURATION
);

assertEquals(7, retryClaim.taskExecution().priority());
assertEquals(2, retryClaim.attempt().attemptNumber());

TaskExecutionData reclaimedTask =
        taskRepository.findById(fixture.taskExecutionId())
                .orElseThrow();

assertEquals("RUNNING", reclaimedTask.status());
assertEquals(7, reclaimedTask.priority());
    }

    @Test
    void shouldMarkTaskFailedWhenRetriesAreExhausted()
            throws SQLException {

        Instant now = now();

        Fixture fixture = createSingleTaskFixture(
                "READY",
                RetryPolicy.noRetries(),
                now
        );

        TaskClaim claim = claimTask(fixture, now, LEASE_DURATION);

        workerTaskExecutor = createExecutor(
                Map.of(
                        fixture.taskId(),
                        context -> {
                            throw new IllegalArgumentException(
                                    "Invalid task input"
                            );
                        }
                )
        );

        Instant completionTime = now.plusSeconds(1);

        TaskExecutionData result = workerTaskExecutor.execute(
                claim,
                completionTime
        );

        assertEquals("FAILED", result.status());
        assertEquals(completionTime, result.completedAt());
        assertNull(result.nextRetryAt());

        List<TaskAttemptData> attempts =
                attemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                );

        assertEquals(1, attempts.size());
        assertEquals("FAILED", attempts.get(0).status());

        assertTrue(
                attempts.get(0).errorMessage()
                        .contains("Invalid task input")
        );

        var persistedLease =
                leaseRepository.findById(claim.lease().id())
                        .orElseThrow();

        assertEquals("RELEASED", persistedLease.status());
    }

    @Test
    void shouldPassDependencyOutputsToDownstreamTask()
            throws SQLException {

        Instant now = now();

        UUID workflowExecutionId = UUID.randomUUID();

        String upstreamTaskId = "upstream";
        String downstreamTaskId = "downstream";

        WorkflowDefinition definition = new WorkflowDefinition(
                "dependency-test-workflow",
                List.of(
                        new TaskDefinition(upstreamTaskId, List.of()),
                        new TaskDefinition(
                                downstreamTaskId,
                                List.of(upstreamTaskId)
                        )
                )
        );

        String definitionJson =
                new WorkflowDefinitionSerializer(objectMapper)
                        .serialize(definition);

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        definition.workflowId(),
                        "RUNNING",
                        definitionJson,
                        now,
                        now,
                        null,
                        0,
                        0
                );

        workflowRepository.save(workflow);
        createdWorkflowIds.add(workflowExecutionId);

        UUID upstreamExecutionId = UUID.randomUUID();
        UUID downstreamExecutionId = UUID.randomUUID();

        taskRepository.save(
                new TaskExecutionData(
                        upstreamExecutionId,
                        workflowExecutionId,
                        upstreamTaskId,
                        "COMPLETED",
                        now.minusSeconds(2),
                        now.minusSeconds(1),
                        1000L,
                        "{\"answer\":42}",
                        null,
                        0,
                        null
                )
        );

        taskRepository.save(
                new TaskExecutionData(
                        downstreamExecutionId,
                        workflowExecutionId,
                        downstreamTaskId,
                        "READY",
                        null,
                        null,
                        null,
                        "{}",
                        null,
                        0,
                        null
                )
        );

        dependencyRepository.saveAll(
                workflowExecutionId,
                List.of(
                        new TaskDependencyData(
                                workflowExecutionId,
                                downstreamTaskId,
                                upstreamTaskId
                        )
                )
        );

        UUID workerId = createWorker(now);

        Fixture fixture = new Fixture(
                workflowExecutionId,
                downstreamExecutionId,
                downstreamTaskId,
                workerId
        );

        TaskClaim claim = claimTask(fixture, now, LEASE_DURATION);

        AtomicReference<Object> receivedValue =
                new AtomicReference<>();

        workerTaskExecutor = createExecutor(
                Map.of(
                        downstreamTaskId,
                        context -> {
                            Object value = context
                                    .getDependencyResult(upstreamTaskId)
                                    .get("answer");

                            receivedValue.set(value);

                            return TaskResult.of(
                                    Map.of("processed", true)
                            );
                        }
                )
        );

        TaskExecutionData result = workerTaskExecutor.execute(
                claim,
                now.plusSeconds(1)
        );

        assertEquals(42, receivedValue.get());
        assertEquals("COMPLETED", result.status());

        TaskExecutionData persistedTask =
                taskRepository.findById(downstreamExecutionId)
                        .orElseThrow();

        assertEquals("COMPLETED", persistedTask.status());
    }

    @Test
    void shouldNotPersistOutcomeWhenLeaseHasExpired()
            throws SQLException {

        Instant now = now();

        Fixture fixture = createSingleTaskFixture(
                "READY",
                RetryPolicy.noRetries(),
                now
        );

        TaskClaim claim = claimTask(
                fixture,
                now,
                Duration.ofSeconds(1)
        );

        workerTaskExecutor = createExecutor(
                Map.of(
                        fixture.taskId(),
                        context -> TaskResult.of(
                                Map.of("result", "completed")
                        )
                )
        );

        assertThrows(
                SQLException.class,
                () -> workerTaskExecutor.execute(
                        claim,
                        now.plusSeconds(2)
                )
        );

        // Task outcome must not be partially persisted.
        TaskExecutionData persistedTask =
                taskRepository.findById(fixture.taskExecutionId())
                        .orElseThrow();

        assertEquals("RUNNING", persistedTask.status());

        // Attempt must remain RUNNING.
        List<TaskAttemptData> attempts =
                attemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                );

        assertEquals(1, attempts.size());
        assertEquals("RUNNING", attempts.get(0).status());

        // Lease remains ACTIVE in the database.
        var persistedLease =
                leaseRepository.findById(claim.lease().id())
                        .orElseThrow();

        assertEquals("ACTIVE", persistedLease.status());
    }

    private WorkerTaskExecutor createExecutor(
            Map<String, TaskHandler> handlers
    ) {

        return new WorkerTaskExecutor(
                connectionFactory,
                workflowRepository,
                taskRepository,
                dependencyRepository,
                attemptRepository,
                leaseRepository,
                 workerLeaseService,    
                new WorkflowDefinitionSerializer(objectMapper),
                objectMapper,
                handlers
        );
    }

    private Fixture createSingleTaskFixture(
            String taskStatus,
            RetryPolicy retryPolicy,
            Instant now
    ) throws SQLException {

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        String taskId = "task-" + UUID.randomUUID();

        WorkflowDefinition definition = new WorkflowDefinition(
                "executor-test-workflow",
                List.of(
                        new TaskDefinition(
                                taskId,
                                List.of(),
                                retryPolicy
                        )
                )
        );

        String definitionJson =
                new WorkflowDefinitionSerializer(objectMapper)
                        .serialize(definition);

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        definition.workflowId(),
                        "RUNNING",
                        definitionJson,
                        now,
                        now,
                        null,
                        0,
                        0
                );

        workflowRepository.save(workflow);

        createdWorkflowIds.add(workflowExecutionId);

        taskRepository.save(
                new TaskExecutionData(
                        taskExecutionId,
                        workflowExecutionId,
                        taskId,
                        taskStatus,
                        null,
                        null,
                        null,
                        "{}",
                        null,
                        0,
                        null
                )
        );

        UUID workerId = createWorker(now);

        return new Fixture(
                workflowExecutionId,
                taskExecutionId,
                taskId,
                workerId
        );
    }

    private TaskClaim claimTask(
            Fixture fixture,
            Instant now,
            Duration leaseDuration
    ) throws SQLException {

        return taskClaimService.claimNextReadyTask(
                fixture.workerId(),
                now,
                leaseDuration
        ).orElseThrow(
                () -> new AssertionError("Expected task to be claimed")
        );
    }

    private UUID createWorker(Instant now) throws SQLException {

        Worker worker = Worker.register(
                "executor-test-worker-" + UUID.randomUUID(),
                "localhost",
                now
        );

        workerRepository.save(WorkerMapper.toData(worker));

        createdWorkerIds.add(worker.id());

        return worker.id();
    }

    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    private record Fixture(
            UUID workflowExecutionId,
            UUID taskExecutionId,
            String taskId,
            UUID workerId
    ) {}
}
