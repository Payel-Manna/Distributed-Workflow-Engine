
package com.workflow.persistence.service;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerMapper;

import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskAttemptRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.repository.WorkerRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.worker.model.Worker;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.PreparedStatement;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class TaskClaimServiceIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;

    private TaskExecutionRepository taskExecutionRepository;
    private TaskAttemptRepository taskAttemptRepository;
    private WorkerRepository workerRepository;
    private WorkerLeaseRepository workerLeaseRepository;
    private WorkflowExecutionRepository workflowExecutionRepository;
    private WorkerLeaseService workerLeaseService;
    private TaskClaimService taskClaimService;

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
             
        workflowExecutionRepository =
        new PostgresWorkflowExecutionRepository(connectionFactory);       

        taskAttemptRepository =
                new PostgresTaskAttemptRepository(connectionFactory);

        workerRepository =
                new PostgresWorkerRepository(connectionFactory);

        workerLeaseRepository =
                new PostgresWorkerLeaseRepository(connectionFactory);

        workerLeaseService = new WorkerLeaseService(
                workerLeaseRepository,
                workerRepository,
                taskExecutionRepository,
                connectionFactory
        );

        taskClaimService = new TaskClaimService(
                connectionFactory,
                taskExecutionRepository,
                taskAttemptRepository,
                workerLeaseService,
                workflowExecutionRepository
        );
    }

//     @AfterEach
//     void tearDown() throws SQLException {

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
    void shouldClaimReadyTaskAndPersistLeaseAndAttempt()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        Fixture fixture = createFixture("READY", null, now);

        Optional<TaskClaim> result =
                taskClaimService.claimNextReadyTask(
                        fixture.workerId(),
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isPresent());

        TaskClaim claim = result.get();

        // Verify the task was claimed.
        TaskExecutionData persistedTask =
                taskExecutionRepository.findById(
                        fixture.taskExecutionId()
                ).orElseThrow();

        assertEquals("RUNNING", persistedTask.status());
        assertEquals(now, persistedTask.startedAt());
        assertEquals(1L, persistedTask.version());
        assertNull(persistedTask.nextRetryAt());

        // Verify the lease was created.
        var persistedLease =
                workerLeaseService.findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                );

        assertTrue(persistedLease.isPresent());
        assertEquals(
                fixture.workerId(),
                persistedLease.get().workerId()
        );

        // Verify the first attempt was created.
        var attempts = taskAttemptRepository.findByTaskExecutionId(
                fixture.taskExecutionId()
        );

        assertEquals(1, attempts.size());

        TaskAttemptData attempt = attempts.get(0);

        assertEquals(1, attempt.attemptNumber());
        assertEquals("RUNNING", attempt.status());
        assertEquals(
                fixture.workerId().toString(),
                attempt.workerId()
        );

        assertEquals(claim.attempt().id(), attempt.id());
        assertEquals(claim.lease().id(), persistedLease.get().id());
    }

    @Test
    void shouldReturnEmptyWhenNoReadyTaskExists()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        Fixture fixture = createFixture("PENDING", null, now);

        Optional<TaskClaim> result =
                taskClaimService.claimNextReadyTask(
                        fixture.workerId(),
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isEmpty());

        TaskExecutionData persistedTask =
                taskExecutionRepository.findById(
                        fixture.taskExecutionId()
                ).orElseThrow();

        assertEquals("PENDING", persistedTask.status());

        assertTrue(
                taskAttemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isEmpty()
        );

        assertTrue(
                workerLeaseService.findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isEmpty()
        );
    }

    @Test
void shouldNotClaimReadyTaskWhenWorkflowDeadlineHasExpired()
        throws SQLException {

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
    Instant expiredDeadline = now.plusSeconds(5);
    Instant claimTime = now.plusSeconds(10);

    Fixture fixture = createFixture(
            "READY",
            null,
            now,
            expiredDeadline
    );

    Optional<TaskClaim> result =
            taskClaimService.claimNextReadyTask(
                    fixture.workerId(),
                    claimTime,
                    LEASE_DURATION
            );

    assertTrue(result.isEmpty());

    TaskExecutionData persistedTask =
            taskExecutionRepository.findById(
                    fixture.taskExecutionId()
            ).orElseThrow();

    assertEquals("READY", persistedTask.status());

    assertTrue(
            taskAttemptRepository.findByTaskExecutionId(
                    fixture.taskExecutionId()
            ).isEmpty()
    );

    assertTrue(
            workerLeaseService.findActiveByTaskExecutionId(
                    fixture.taskExecutionId()
            ).isEmpty()
    );
}

    @Test
    void shouldNotClaimTaskBeforeRetryDeadline()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        Instant retryDeadline = now.plusSeconds(60);

        Fixture fixture = createFixture(
                "READY",
                retryDeadline,
                now
        );

        Optional<TaskClaim> result =
                taskClaimService.claimNextReadyTask(
                        fixture.workerId(),
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isEmpty());

        TaskExecutionData persistedTask =
                taskExecutionRepository.findById(
                        fixture.taskExecutionId()
                ).orElseThrow();

        assertEquals("READY", persistedTask.status());
        assertEquals(retryDeadline, persistedTask.nextRetryAt());

        assertTrue(
                taskAttemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isEmpty()
        );

        assertTrue(
                workerLeaseService.findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isEmpty()
        );
    }

    @Test
    void shouldClaimTaskWhenRetryDeadlineHasPassed()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        Instant retryDeadline = now.minusSeconds(1);

        Fixture fixture = createFixture(
                "READY",
                retryDeadline,
                now
        );

        Optional<TaskClaim> result =
                taskClaimService.claimNextReadyTask(
                        fixture.workerId(),
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isPresent());

        TaskExecutionData persistedTask =
                taskExecutionRepository.findById(
                        fixture.taskExecutionId()
                ).orElseThrow();

        assertEquals("RUNNING", persistedTask.status());
        assertNull(persistedTask.nextRetryAt());

        assertEquals(
                1,
                taskAttemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                ).size()
        );
    }

    @Test
    void shouldRollbackTaskAndLeaseWhenAttemptCreationFails()
            throws SQLException {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        Fixture fixture = createFixture("READY", null, now);

        // Inject a failure specifically when the attempt is inserted.
        TaskAttemptRepository failingRepository =
                createFailingAttemptRepository(taskAttemptRepository);

        TaskClaimService failingClaimService = new TaskClaimService(
                connectionFactory,
                taskExecutionRepository,
                failingRepository,
                workerLeaseService,
                workflowExecutionRepository
        );

        assertThrows(
                SQLException.class,
                () -> failingClaimService.claimNextReadyTask(
                        fixture.workerId(),
                        now,
                        LEASE_DURATION
                )
        );

        // The task update must have rolled back.
        TaskExecutionData persistedTask =
                taskExecutionRepository.findById(
                        fixture.taskExecutionId()
                ).orElseThrow();

        assertEquals("READY", persistedTask.status());
        assertEquals(0L, persistedTask.version());
        assertNull(persistedTask.startedAt());

        // The lease insertion must have rolled back too.
        assertTrue(
                workerLeaseService.findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isEmpty()
        );

        // No attempt should have been persisted.
        assertTrue(
                taskAttemptRepository.findByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isEmpty()
        );
    }
    
    @Test
void shouldRecordMaximumConcurrencyAsOneForSingleClaim()
        throws SQLException {

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

    Fixture fixture = createFixture("READY", null, now);

    Optional<TaskClaim> result =
            taskClaimService.claimNextReadyTask(
                    fixture.workerId(),
                    now,
                    LEASE_DURATION
            );

    assertTrue(result.isPresent());

    WorkflowExecutionData workflow =
            workflowExecutionRepository.findById(
                    fixture.workflowExecutionId()
            ).orElseThrow();

    assertEquals(1, workflow.maxObservedConcurrency());
}


    @Test
    void shouldAllowOnlyOneWorkerToClaimTheSameTask()
            throws Exception {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        Fixture fixture = createFixture("READY", null, now);

        UUID secondWorkerId = createWorker(now);

        CountDownLatch startSignal = new CountDownLatch(1);

        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            Future<Optional<TaskClaim>> firstFuture =
                    executor.submit(() -> {
                        startSignal.await();

                        return taskClaimService.claimNextReadyTask(
                                fixture.workerId(),
                                now,
                                LEASE_DURATION
                        );
                    });

            Future<Optional<TaskClaim>> secondFuture =
                    executor.submit(() -> {
                        startSignal.await();

                        return taskClaimService.claimNextReadyTask(
                                secondWorkerId,
                                now,
                                LEASE_DURATION
                        );
                    });

            startSignal.countDown();

            Optional<TaskClaim> firstResult =
                    firstFuture.get(15, TimeUnit.SECONDS);

            Optional<TaskClaim> secondResult =
                    secondFuture.get(15, TimeUnit.SECONDS);

            int successfulClaims =
                    (firstResult.isPresent() ? 1 : 0)
                    + (secondResult.isPresent() ? 1 : 0);

            assertEquals(1, successfulClaims);

            // Exactly one attempt must exist.
            assertEquals(
                    1,
                    taskAttemptRepository.findByTaskExecutionId(
                            fixture.taskExecutionId()
                    ).size()
            );

            // Exactly one active lease must exist.
            assertTrue(
                    workerLeaseService.findActiveByTaskExecutionId(
                            fixture.taskExecutionId()
                    ).isPresent()
            );

            TaskExecutionData persistedTask =
                    taskExecutionRepository.findById(
                            fixture.taskExecutionId()
                    ).orElseThrow();

            assertEquals("RUNNING", persistedTask.status());
            assertEquals(1L, persistedTask.version());

        } finally {
            executor.shutdownNow();
        }
    }

    @Test
void shouldTrackMaximumConcurrencyAcrossMultipleTasks()
        throws SQLException {

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

    Fixture fixture = createFixture("READY", null, now);

    UUID secondTaskId = createTaskForWorkflow(
            fixture.workflowExecutionId(),
            "task-second",
            "READY"
    );

    UUID thirdTaskId = createTaskForWorkflow(
            fixture.workflowExecutionId(),
            "task-third",
            "READY"
    );

    UUID secondWorkerId = createWorker(now);
    UUID thirdWorkerId = createWorker(now);

    assertTrue(taskClaimService.claimNextReadyTask(
            fixture.workerId(), now, LEASE_DURATION
    ).isPresent());

    assertTrue(taskClaimService.claimNextReadyTask(
            secondWorkerId, now, LEASE_DURATION
    ).isPresent());

    assertTrue(taskClaimService.claimNextReadyTask(
            thirdWorkerId, now, LEASE_DURATION
    ).isPresent());

    WorkflowExecutionData workflow =
            workflowExecutionRepository.findById(
                    fixture.workflowExecutionId()
            ).orElseThrow();

    assertEquals(3, workflow.maxObservedConcurrency());

    assertEquals(
            "RUNNING",
            taskExecutionRepository.findById(secondTaskId)
                    .orElseThrow().status()
    );

    assertEquals(
            "RUNNING",
            taskExecutionRepository.findById(thirdTaskId)
                    .orElseThrow().status()
    );
}

@Test
void shouldTrackMaximumConcurrencyForSimultaneousClaims()
        throws Exception {

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

    Fixture fixture = createFixture("READY", null, now);

    createTaskForWorkflow(
            fixture.workflowExecutionId(),
            "task-parallel",
            "READY"
    );

    UUID secondWorkerId = createWorker(now);

    CountDownLatch startSignal = new CountDownLatch(1);

    ExecutorService executor = Executors.newFixedThreadPool(2);

    try {
        Future<Optional<TaskClaim>> firstFuture =
                executor.submit(() -> {
                    startSignal.await();

                    return taskClaimService.claimNextReadyTask(
                            fixture.workerId(),
                            now,
                            LEASE_DURATION
                    );
                });

        Future<Optional<TaskClaim>> secondFuture =
                executor.submit(() -> {
                    startSignal.await();

                    return taskClaimService.claimNextReadyTask(
                            secondWorkerId,
                            now,
                            LEASE_DURATION
                    );
                });

        startSignal.countDown();

        Optional<TaskClaim> firstResult =
                firstFuture.get(15, TimeUnit.SECONDS);

        Optional<TaskClaim> secondResult =
                secondFuture.get(15, TimeUnit.SECONDS);

        assertTrue(firstResult.isPresent());
        assertTrue(secondResult.isPresent());

        WorkflowExecutionData workflow =
                workflowExecutionRepository.findById(
                        fixture.workflowExecutionId()
                ).orElseThrow();

        assertEquals(2, workflow.maxObservedConcurrency());

    } finally {
        executor.shutdownNow();
    }
}

@Test
void shouldClaimHigherPriorityTaskBeforeOlderLowerPriorityTask()
        throws SQLException {

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

    Fixture fixture = createFixture("READY", null, now);

    // The oldest task has the lowest priority.
    setPriorityAndCreatedAt(
            fixture.taskExecutionId(),
            -5,
            now.minusSeconds(30)
    );

    createPriorityTask(
            fixture.workflowExecutionId(),
            "priority-medium",
            5,
            now.minusSeconds(20)
    );

    createPriorityTask(
            fixture.workflowExecutionId(),
            "priority-high",
            10,
            now.minusSeconds(10)
    );

    Optional<TaskClaim> result =
            taskClaimService.claimNextReadyTask(
                    fixture.workerId(),
                    now,
                    LEASE_DURATION
            );

    assertTrue(result.isPresent());

    assertEquals(
            "priority-high",
            result.get().taskExecution().taskId()
    );
}
@Test
void shouldClaimEqualPriorityTasksInFifoOrder()
        throws SQLException {

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

    Fixture fixture = createFixture("READY", null, now);

    setPriorityAndCreatedAt(
            fixture.taskExecutionId(),
            5,
            now.minusSeconds(30)
    );

    createPriorityTask(
            fixture.workflowExecutionId(),
            "fifo-second",
            5,
            now.minusSeconds(20)
    );

    createPriorityTask(
            fixture.workflowExecutionId(),
            "fifo-third",
            5,
            now.minusSeconds(10)
    );

    String firstTaskId = taskExecutionRepository
        .findById(fixture.taskExecutionId())
        .orElseThrow()
        .taskId();

String[] expectedOrder = {
        firstTaskId,
        "fifo-second",
        "fifo-third"
};

    for (String expectedTaskId : expectedOrder) {

        Optional<TaskClaim> result =
                taskClaimService.claimNextReadyTask(
                        fixture.workerId(),
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isPresent());

        assertEquals(
                expectedTaskId,
                result.get().taskExecution().taskId()
        );
    }
}

@Test
void shouldOrderNegativePrioritiesFromHighestToLowest()
        throws SQLException {

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

    Fixture fixture = createFixture("READY", null, now);

    setPriorityAndCreatedAt(
            fixture.taskExecutionId(),
            -20,
            now.minusSeconds(30)
    );

    createPriorityTask(
            fixture.workflowExecutionId(),
            "negative-priority-one",
            -1,
            now.minusSeconds(20)
    );

    createPriorityTask(
            fixture.workflowExecutionId(),
            "negative-priority-five",
            -5,
            now.minusSeconds(10)
    );

    String[] expectedOrder = {
            "negative-priority-one",
            "negative-priority-five",
            taskExecutionRepository
                    .findById(fixture.taskExecutionId())
                    .orElseThrow()
                    .taskId()
    };

    for (String expectedTaskId : expectedOrder) {

        Optional<TaskClaim> result =
                taskClaimService.claimNextReadyTask(
                        fixture.workerId(),
                        now,
                        LEASE_DURATION
                );

        assertTrue(result.isPresent());

        assertEquals(
                expectedTaskId,
                result.get().taskExecution().taskId()
        );
    }
}

private UUID createPriorityTask(
        UUID workflowExecutionId,
        String taskId,
        int priority,
        Instant createdAt
) throws SQLException {

    UUID taskExecutionId = UUID.randomUUID();

    TaskExecutionData task = new TaskExecutionData(
            taskExecutionId,
            workflowExecutionId,
            taskId,
            "READY",
            null,
            null,
            null,
            "{}",
            null,
            0,
            null,
            priority
    );

    taskExecutionRepository.save(task);

    setPriorityAndCreatedAt(
            taskExecutionId,
            priority,
            createdAt
    );

    return taskExecutionId;
}


@Test
void shouldRotateAcrossThreeWorkflowsBeforeReturningToFirst()
        throws SQLException {

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

    Fixture first = createFixture("READY", null, now);
    Fixture second = createFixture("READY", null, now);
    Fixture third = createFixture("READY", null, now);

    // Each workflow has two READY tasks.
    createTaskForWorkflow(
            first.workflowExecutionId(), "first-extra", "READY");
    createTaskForWorkflow(
            second.workflowExecutionId(), "second-extra", "READY");
    createTaskForWorkflow(
            third.workflowExecutionId(), "third-extra", "READY");

    UUID workerId = first.workerId();

    TaskClaim claim1 = taskClaimService.claimNextReadyTask(
            workerId, now, LEASE_DURATION).orElseThrow();

    TaskClaim claim2 = taskClaimService.claimNextReadyTask(
            workerId, now.plus(1, ChronoUnit.MICROS),
            LEASE_DURATION).orElseThrow();

    TaskClaim claim3 = taskClaimService.claimNextReadyTask(
            workerId, now.plus(2, ChronoUnit.MICROS),
            LEASE_DURATION).orElseThrow();

    TaskClaim claim4 = taskClaimService.claimNextReadyTask(
            workerId, now.plus(3, ChronoUnit.MICROS),
            LEASE_DURATION).orElseThrow();

    UUID workflow1 =
            claim1.taskExecution().workflowExecutionId();
    UUID workflow2 =
            claim2.taskExecution().workflowExecutionId();
    UUID workflow3 =
            claim3.taskExecution().workflowExecutionId();
    UUID workflow4 =
            claim4.taskExecution().workflowExecutionId();

    assertNotEquals(workflow1, workflow2);
    assertNotEquals(workflow2, workflow3);
    assertNotEquals(workflow1, workflow3);

    assertEquals(
            workflow1,
            workflow4,
            "The first workflow should receive another turn "
                    + "after all three workflows have been served"
    );
}


private void setPriorityAndCreatedAt(
        UUID taskExecutionId,
        int priority,
        Instant createdAt
) throws SQLException {

    String sql = """
            UPDATE task_executions
            SET priority = ?,
                created_at = ?
            WHERE id = ?
            """;

    try (Connection connection = connectionFactory.getConnection();
         PreparedStatement statement =
                 connection.prepareStatement(sql)) {

        statement.setInt(1, priority);
        statement.setTimestamp(
                2,
                java.sql.Timestamp.from(createdAt)
        );
        statement.setObject(3, taskExecutionId);

        assertEquals(
                1,
                statement.executeUpdate(),
                "Expected exactly one task to be updated"
        );
    }
}

private UUID createTaskForWorkflow(
        UUID workflowExecutionId,
        String taskId,
        String status
) throws SQLException {

    UUID taskExecutionId = UUID.randomUUID();

    TaskExecutionData task = new TaskExecutionData(
            taskExecutionId,
            workflowExecutionId,
            taskId,
            status,
            null,
            null,
            null,
            "{}",
            null,
            0,
            null
    );

    taskExecutionRepository.save(task);

    return taskExecutionId;
}


       private Fixture createFixture(
        String taskStatus,
        Instant nextRetryAt,
        Instant now
) throws SQLException {

    return createFixture(
            taskStatus,
            nextRetryAt,
            now,
            null
    );
}

    private Fixture createFixture(
            String taskStatus,
            Instant nextRetryAt,
            Instant now,
            Instant deadlineAt
    ) throws SQLException {

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        createdWorkflowIds.add(workflowExecutionId);

        WorkflowExecutionData workflow =
        new WorkflowExecutionData(
                workflowExecutionId,
                "claim-test-workflow-" + UUID.randomUUID(),
                "RUNNING",
                "{}",
                now,
                now,
                null,
                deadlineAt,
                0,
                0,
                null,
                null
        );

        new PostgresWorkflowExecutionRepository(connectionFactory)
                .save(workflow);

        TaskExecutionData task = new TaskExecutionData(
                taskExecutionId,
                workflowExecutionId,
                "task-" + UUID.randomUUID(),
                taskStatus,
                null,
                null,
                null,
                "{}",
                null,
                0,
                nextRetryAt
        );

        taskExecutionRepository.save(task);

        UUID workerId = createWorker(now);

        return new Fixture(
                workflowExecutionId,
                taskExecutionId,
                workerId
        );
    }

    private UUID createWorker(Instant now) throws SQLException {

        Worker worker = Worker.register(
                "claim-test-worker-" + UUID.randomUUID(),
                "localhost",
                now
        );

        workerRepository.save(WorkerMapper.toData(worker));

        createdWorkerIds.add(worker.id());

        return worker.id();
    }

    private TaskAttemptRepository createFailingAttemptRepository(
            TaskAttemptRepository delegate
    ) {

        return (TaskAttemptRepository) Proxy.newProxyInstance(
                TaskAttemptRepository.class.getClassLoader(),
                new Class<?>[]{TaskAttemptRepository.class},
                (proxy, method, args) -> {

                    if ("save".equals(method.getName())
                            && args != null
                            && args.length == 2
                            && args[0] instanceof Connection) {

                        throw new SQLException(
                                "Injected failure during attempt creation"
                        );
                    }

                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException exception) {
                        throw exception.getCause();
                    }
                }
        );
    }

    private record Fixture(
            UUID workflowExecutionId,
            UUID taskExecutionId,
            UUID workerId
    ) {}
}
