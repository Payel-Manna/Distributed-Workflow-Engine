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
import com.workflow.observability.WorkflowMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import com.workflow.worker.model.Worker;
import com.workflow.worker.model.WorkerLease;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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

    private final Set<UUID> workflowExecutionIds = new HashSet<>();
    private final Set<UUID> workerIds = new HashSet<>();

    private SimpleMeterRegistry metricsRegistry;
    private WorkflowMetrics metrics;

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
    
        metricsRegistry = new SimpleMeterRegistry();
        metrics = new WorkflowMetrics(metricsRegistry);        
        recoveryService = new WorkerCrashRecoveryService(
                connectionFactory,
                leaseRepository,
                taskRepository,
                attemptRepository,
                workflowRepository,
                serializer,
                metrics
        );

        
    }
    
    @AfterEach
void cleanUp() throws SQLException {
    try {
        if (connectionFactory != null) {
            try (Connection connection = connectionFactory.getConnection()) {
                connection.setAutoCommit(false);

                try {
                    try (PreparedStatement statement =
                                 connection.prepareStatement(
                                         "DELETE FROM workflow_executions WHERE id = ?"
                                 )) {

                        for (UUID id : workflowExecutionIds) {
                            statement.setObject(1, id);
                            statement.addBatch();
                        }

                        if (!workflowExecutionIds.isEmpty()) {
                            statement.executeBatch();
                        }
                    }

                    try (PreparedStatement statement =
                                 connection.prepareStatement(
                                         "DELETE FROM workers WHERE id = ?"
                                 )) {

                        for (UUID id : workerIds) {
                            statement.setObject(1, id);
                            statement.addBatch();
                        }

                        if (!workerIds.isEmpty()) {
                            statement.executeBatch();
                        }
                    }

                    connection.commit();

                } catch (SQLException | RuntimeException exception) {
                    connection.rollback();
                    throw exception;
                }
            }
        }
    } finally {
        workflowExecutionIds.clear();
        workerIds.clear();

        if (metricsRegistry != null) {
            metricsRegistry.close();
        }

        if (connectionFactory != null) {
            connectionFactory.close();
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

        assertEquals(
        1.0,
        metricsRegistry.get("worker.task.recoveries")
                .counter()
                .count()
        );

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
    // TEST 4: Concurrent recovery must not recover twice
    // --------------------------------------------------

    @Test
    void shouldRecoverSameLeaseOnlyOnceConcurrently() throws Exception {

        Fixture fixture = createRunningTaskFixture(3, 1);

        Instant recoveryTime = fixture.now().plusSeconds(6);

        ExecutorService executor = Executors.newFixedThreadPool(2);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        try {
            Future<WorkerCrashRecoveryService.RecoverySummary> first =
                    executor.submit(() -> {
                        ready.countDown();
                        start.await();
                        return recoveryService.recoverExpiredLeases(recoveryTime);
                    });

            Future<WorkerCrashRecoveryService.RecoverySummary> second =
                    executor.submit(() -> {
                        ready.countDown();
                        start.await();
                        return recoveryService.recoverExpiredLeases(recoveryTime);
                    });

            // Ensure both threads are ready before starting recovery.
            assertTrue(ready.await(5, TimeUnit.SECONDS));

            // Release both recovery processes simultaneously.
            start.countDown();

            WorkerCrashRecoveryService.RecoverySummary firstSummary =
                    first.get(15, TimeUnit.SECONDS);

            WorkerCrashRecoveryService.RecoverySummary secondSummary =
                    second.get(15, TimeUnit.SECONDS);

            int totalDiscovered =
                    firstSummary.discoveredLeases()
                    + secondSummary.discoveredLeases();

            int totalRecovered =
                    firstSummary.recoveredLeases()
                    + secondSummary.recoveredLeases();

            int totalRetried =
                    firstSummary.retriedTasks()
                    + secondSummary.retriedTasks();

            int totalSkipped =
                    firstSummary.skippedLeases()
                    + secondSummary.skippedLeases();

            // Exactly one process must recover the lease.
            assertEquals(1, totalRecovered);
             
            assertEquals(
        1.0,
        metricsRegistry.get("worker.task.recoveries")
                .counter()
                .count(),
        "A lease recovered by two competing processes must count only once"
);

            // Exactly one retry must be scheduled.
            assertEquals(1, totalRetried);

            // Both processes may discover the lease, or one may
            // discover it after the other has already recovered it.
            assertTrue(totalDiscovered >= 1);
            assertTrue(totalDiscovered <= 2);

            // Every discovered lease must be either recovered or skipped.
            assertEquals(totalDiscovered, totalRecovered + totalSkipped);

            // Verify task state.
            TaskExecutionData task = taskRepository
                    .findById(fixture.taskExecutionId())
                    .orElseThrow();

            assertEquals("READY", task.status());
            assertNotNull(task.nextRetryAt());

            // Verify only one attempt was failed.
            List<TaskAttemptData> attempts =
                    attemptRepository.findByTaskExecutionId(
                            fixture.taskExecutionId()
                    );

            assertEquals(1, attempts.size());
            assertEquals("FAILED", attempts.get(0).status());

            // Verify lease was expired exactly once.
            WorkerLeaseDataAssertions.assertExpired(
                    leaseRepository,
                    fixture.leaseId()
            );

        } finally {
            start.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
 

    // --------------------------------------------------
    // TEST 5: Recover multiple expired leases in one cycle
    // --------------------------------------------------

    @Test
    void shouldRecoverMultipleExpiredLeasesInOneCycle() throws Exception {

        Fixture firstFixture = createRunningTaskFixture(3, 1);
        Fixture secondFixture = createRunningTaskFixture(2, 1);

        Instant recoveryTime = Instant.now()
                .plusSeconds(10)
                .truncatedTo(ChronoUnit.MICROS);

        WorkerCrashRecoveryService.RecoverySummary summary =
                recoveryService.recoverExpiredLeases(recoveryTime);

        assertEquals(2, summary.discoveredLeases());
        assertEquals(2, summary.recoveredLeases());
        assertEquals(2, summary.retriedTasks());
        assertEquals(0, summary.failedTasks());
        assertEquals(0, summary.skippedLeases());

        // Verify first task.
        TaskExecutionData firstTask = taskRepository
                .findById(firstFixture.taskExecutionId())
                .orElseThrow();

        assertEquals("READY", firstTask.status());
        assertNotNull(firstTask.nextRetryAt());

        // Verify second task.
        TaskExecutionData secondTask = taskRepository
                .findById(secondFixture.taskExecutionId())
                .orElseThrow();

        assertEquals("READY", secondTask.status());
        assertNotNull(secondTask.nextRetryAt());

        // Verify both abandoned attempts.
        List<TaskAttemptData> firstAttempts =
                attemptRepository.findByTaskExecutionId(
                        firstFixture.taskExecutionId()
                );

        List<TaskAttemptData> secondAttempts =
                attemptRepository.findByTaskExecutionId(
                        secondFixture.taskExecutionId()
                );

        assertEquals(1, firstAttempts.size());
        assertEquals("FAILED", firstAttempts.get(0).status());

        assertEquals(1, secondAttempts.size());
        assertEquals("FAILED", secondAttempts.get(0).status());

        // Verify both leases expired.
        WorkerLeaseDataAssertions.assertExpired(
                leaseRepository,
                firstFixture.leaseId()
        );

        WorkerLeaseDataAssertions.assertExpired(
                leaseRepository,
                secondFixture.leaseId()
        );
    }


       

@Test
void shouldContinueRecoveringOtherLeasesWhenOneLeaseFails() throws Exception {

    // First fixture will fail during recovery.
    Fixture invalidFixture = createRunningTaskFixture(3, 1);

    // Second fixture should recover successfully.
    Fixture validFixture = createRunningTaskFixture(3, 1);

    WorkflowDefinitionSerializer serializer =
            new WorkflowDefinitionSerializer(new ObjectMapper());

    // Valid JSON, but it does not contain the task "process-payment".
    WorkflowDefinition invalidDefinition = new WorkflowDefinition(
            "invalid-recovery-workflow-" + UUID.randomUUID(),
            List.of(
                    new TaskDefinition(
                            "different-task",
                            List.of(),
                            RetryPolicy.noRetries()
                    )
            )
    );

    String invalidJson = serializer.serialize(invalidDefinition);

    // Corrupt only the first workflow's logical definition.
    try (Connection connection = connectionFactory.getConnection();
         PreparedStatement statement = connection.prepareStatement("""
                 UPDATE workflow_executions
                 SET definition_json = ?::jsonb
                 WHERE id = (
                     SELECT workflow_execution_id
                     FROM task_executions
                     WHERE id = ?
                 )
                 """)) {

        statement.setString(1, invalidJson);
        statement.setObject(2, invalidFixture.taskExecutionId());

        assertEquals(1, statement.executeUpdate());
    }

    // Make the invalid lease expire before the valid lease.
    try (Connection connection = connectionFactory.getConnection();
         PreparedStatement statement = connection.prepareStatement("""
                 UPDATE worker_leases
                 SET expires_at = ?
                 WHERE id = ?
                 """)) {

        statement.setObject(
                1,
                java.sql.Timestamp.from(
                        invalidFixture.now().plusSeconds(1)
                )
        );
        statement.setObject(2, invalidFixture.leaseId());

        assertEquals(1, statement.executeUpdate());
    }

    Instant recoveryTime = validFixture.now().plusSeconds(6);

    WorkerCrashRecoveryService.RecoverySummary summary =
            recoveryService.recoverExpiredLeases(recoveryTime);

    // Verify recovery summary.
    assertEquals(2, summary.discoveredLeases());
    assertEquals(1, summary.recoveredLeases());
    assertEquals(1, summary.retriedTasks());
    assertEquals(0, summary.failedTasks());
    assertEquals(0, summary.skippedLeases());
    assertEquals(1, summary.recoveryErrors());

    // -----------------------------------------------
    // First fixture: recovery failed and rolled back.
    // -----------------------------------------------

    TaskExecutionData invalidTask = taskRepository
            .findById(invalidFixture.taskExecutionId())
            .orElseThrow();

    assertEquals("RUNNING", invalidTask.status());

    List<TaskAttemptData> invalidAttempts =
            attemptRepository.findByTaskExecutionId(
                    invalidFixture.taskExecutionId()
            );

    assertEquals(1, invalidAttempts.size());
    assertEquals("RUNNING", invalidAttempts.get(0).status());

    var invalidLease = leaseRepository
            .findById(invalidFixture.leaseId())
            .orElseThrow();

    assertEquals("ACTIVE", invalidLease.status());

    // -----------------------------------------------
    // Second fixture: recovery succeeded.
    // -----------------------------------------------

    TaskExecutionData validTask = taskRepository
            .findById(validFixture.taskExecutionId())
            .orElseThrow();

    assertEquals("READY", validTask.status());
    assertNotNull(validTask.nextRetryAt());

    List<TaskAttemptData> validAttempts =
            attemptRepository.findByTaskExecutionId(
                    validFixture.taskExecutionId()
            );

    assertEquals(1, validAttempts.size());
    assertEquals("FAILED", validAttempts.get(0).status());

    WorkerLeaseDataAssertions.assertExpired(
            leaseRepository,
            validFixture.leaseId()
    );
}

    
@Test
void shouldCancelAbandonedTaskWhenWorkflowIsCancelling() throws Exception {

    Fixture fixture = createRunningTaskFixture(3, 1);

    // Simulate a cancellation request after the worker has started.
    try (Connection connection = connectionFactory.getConnection();
         PreparedStatement statement = connection.prepareStatement("""
                 UPDATE workflow_executions
                 SET status = 'CANCELLING'
                 WHERE id = (
                     SELECT workflow_execution_id
                     FROM task_executions
                     WHERE id = ?
                 )
                 """)) {

        statement.setObject(1, fixture.taskExecutionId());
        assertEquals(1, statement.executeUpdate());
    }

    Instant recoveryTime = fixture.now().plusSeconds(6);

    WorkerCrashRecoveryService.RecoverySummary summary =
            recoveryService.recoverExpiredLeases(recoveryTime);

    assertEquals(1, summary.discoveredLeases());
    assertEquals(1, summary.recoveredLeases());
    assertEquals(0, summary.retriedTasks());
    assertEquals(0, summary.failedTasks());
    assertEquals(0, summary.recoveryErrors());

    TaskExecutionData task = taskRepository
            .findById(fixture.taskExecutionId())
            .orElseThrow();

    assertEquals("CANCELLED", task.status());
    assertNotNull(task.completedAt());
    assertNull(task.nextRetryAt());
    assertEquals(
            "Workflow cancellation requested; worker lease expired",
            task.failureMessage()
    );

    List<TaskAttemptData> attempts =
            attemptRepository.findByTaskExecutionId(
                    fixture.taskExecutionId()
            );

    assertEquals(1, attempts.size());
    assertEquals("CANCELLED", attempts.get(0).status());
    assertNotNull(attempts.get(0).completedAt());

    WorkerLeaseDataAssertions.assertExpired(
            leaseRepository,
            fixture.leaseId()
    );

    WorkflowExecutionData workflow = workflowRepository
            .findById(task.workflowExecutionId())
            .orElseThrow();

    assertEquals("CANCELLED", workflow.status());
    assertNotNull(workflow.completedAt());
}


@Test
void shouldFinalizeCancellationOnlyAfterAllRunningTasksAreRecovered()
        throws Exception {

    MultiTaskCancellationFixture fixture =
            createCancellingWorkflowWithRunningTasks(2);

    Instant recoveryTime = fixture.now().plusSeconds(6);
    // Keep the second lease unexpired during the first recovery.
try (Connection connection = connectionFactory.getConnection();
     PreparedStatement statement = connection.prepareStatement("""
             UPDATE worker_leases
             SET expires_at = ?
             WHERE id = ?
             """)) {

    statement.setObject(
            1,
            java.sql.Timestamp.from(recoveryTime.plusSeconds(30))
    );
    statement.setObject(2, fixture.tasks().get(1).leaseId());

    assertEquals(1, statement.executeUpdate());
}

    // Recover the first expired lease.
    WorkerCrashRecoveryService.RecoverySummary firstSummary =
            recoveryService.recoverExpiredLeases(recoveryTime);

    assertEquals(1, firstSummary.recoveredLeases());
    assertEquals(0, firstSummary.retriedTasks());
    assertEquals(0, firstSummary.failedTasks());
    assertEquals(0, firstSummary.recoveryErrors());

    WorkflowExecutionData workflowAfterFirstRecovery =
            workflowRepository.findById(fixture.workflowExecutionId())
                    .orElseThrow();

    // The second task is still RUNNING, so cancellation is not finalized.
    assertEquals("CANCELLING", workflowAfterFirstRecovery.status());
    assertNull(workflowAfterFirstRecovery.completedAt());

   
long cancelledAfterFirstRecovery = 0;

for (TaskFixture taskFixture : fixture.tasks()) {
    TaskExecutionData task = taskRepository
            .findById(taskFixture.taskExecutionId())
            .orElseThrow();

    if ("CANCELLED".equals(task.status())) {
        cancelledAfterFirstRecovery++;
    }
}

assertEquals(1, cancelledAfterFirstRecovery);

// Now expire the second lease so the next recovery can process it.
try (Connection connection = connectionFactory.getConnection();
     PreparedStatement statement = connection.prepareStatement("""
             UPDATE worker_leases
             SET expires_at = ?
             WHERE id = ?
             """)) {

    statement.setObject(
            1,
            java.sql.Timestamp.from(recoveryTime.minusSeconds(1))
    );
    statement.setObject(2, fixture.tasks().get(1).leaseId());

    assertEquals(1, statement.executeUpdate());
}

    // Recover the remaining expired lease.
    WorkerCrashRecoveryService.RecoverySummary secondSummary =
            recoveryService.recoverExpiredLeases(recoveryTime);

    assertEquals(1, secondSummary.recoveredLeases());
    assertEquals(0, secondSummary.retriedTasks());
    assertEquals(0, secondSummary.failedTasks());
    assertEquals(0, secondSummary.recoveryErrors());

    WorkflowExecutionData finalWorkflow =
            workflowRepository.findById(fixture.workflowExecutionId())
                    .orElseThrow();

    assertEquals("CANCELLED", finalWorkflow.status());
    assertNotNull(finalWorkflow.completedAt());

    for (TaskFixture taskFixture : fixture.tasks()) {

        TaskExecutionData task = taskRepository
                .findById(taskFixture.taskExecutionId())
                .orElseThrow();

        assertEquals("CANCELLED", task.status());
        assertNotNull(task.completedAt());
        assertNull(task.nextRetryAt());

        List<TaskAttemptData> attempts =
                attemptRepository.findByTaskExecutionId(
                        taskFixture.taskExecutionId()
                );

        assertEquals(1, attempts.size());
        assertEquals("CANCELLED", attempts.get(0).status());

        WorkerLeaseDataAssertions.assertExpired(
                leaseRepository,
                taskFixture.leaseId()
        );
    }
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
        
        UUID workflowExecutionId = UUID.randomUUID();
        workflowExecutionIds.add(workflowExecutionId);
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

UUID workerId = worker.id();
workerIds.add(workerId);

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


private MultiTaskCancellationFixture createCancellingWorkflowWithRunningTasks(
        int taskCount
) throws Exception {

    if (taskCount < 1) {
        throw new IllegalArgumentException("taskCount must be positive");
    }

    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

    UUID workflowExecutionId = UUID.randomUUID();
    workflowExecutionIds.add(workflowExecutionId);

    String workflowId = "cancelling-recovery-" + UUID.randomUUID();

    RetryPolicy retryPolicy = RetryPolicy.exponentialBackoff(
            3,
            1000,
            2.0,
            10000
    );

    List<TaskDefinition> definitions = new java.util.ArrayList<>();

    for (int i = 1; i <= taskCount; i++) {
        definitions.add(new TaskDefinition(
                "process-payment-" + i,
                List.of(),
                retryPolicy
        ));
    }

    WorkflowDefinition definition =
            new WorkflowDefinition(workflowId, definitions);

    WorkflowDefinitionSerializer serializer =
            new WorkflowDefinitionSerializer(new ObjectMapper());

    WorkflowExecutionData workflow = new WorkflowExecutionData(
            workflowExecutionId,
            workflowId,
            "CANCELLING",
            serializer.serialize(definition),
            now,
            now,
            null,
            taskCount,
            0
    );

    workflowRepository.save(workflow);

    List<TaskFixture> taskFixtures = new java.util.ArrayList<>();

    for (int i = 1; i <= taskCount; i++) {

        String taskId = "process-payment-" + i;
        UUID taskExecutionId = UUID.randomUUID();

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
        workerIds.add(worker.id());

        WorkerLease lease = leaseService.acquire(
                taskExecutionId,
                worker.id(),
                now,
                Duration.ofSeconds(5)
        );

        TaskAttemptData attempt = new TaskAttemptData(
                UUID.randomUUID(),
                taskExecutionId,
                1,
                "RUNNING",
                worker.id().toString(),
                attemptStartedAt,
                null,
                null,
                null
        );

        attemptRepository.save(attempt);

        taskFixtures.add(new TaskFixture(
                taskExecutionId,
                lease.id()
        ));
    }

    return new MultiTaskCancellationFixture(
            workflowExecutionId,
            now,
            List.copyOf(taskFixtures)
    );
}

private record TaskFixture(
        UUID taskExecutionId,
        UUID leaseId
) {
}

private record MultiTaskCancellationFixture(
        UUID workflowExecutionId,
        Instant now,
        List<TaskFixture> tasks
) {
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
