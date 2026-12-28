
package com.workflow.persistence.service;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerMapper;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.worker.model.Worker;
import com.workflow.worker.model.WorkerLease;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;

import java.util.HashSet;
import java.util.Set;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class WorkerLeaseServiceIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;

    private WorkerLeaseRepository leaseRepository;
    private WorkerRepository workerRepository;
    private TaskExecutionRepository taskRepository;

    private WorkerLeaseService leaseService;
    
    private final Set<UUID> createdWorkflowIds = new HashSet<>();
    private final Set<UUID> createdWorkerIds = new HashSet<>();
     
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
    @BeforeEach
    void setUp() {
        DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        leaseRepository = new PostgresWorkerLeaseRepository(
                connectionFactory
        );

        workerRepository = new PostgresWorkerRepository(
                connectionFactory
        );

        taskRepository = new PostgresTaskExecutionRepository(
                connectionFactory
        );

        leaseService = new WorkerLeaseService(
                leaseRepository,
                workerRepository,
                taskRepository,
                connectionFactory
        );
    }

    @Test
    void shouldAcquireLeaseForReadyTask() throws Exception {
        Fixture fixture = createFixture("READY");

        WorkerLease lease = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        assertNotNull(lease.id());
        assertEquals(fixture.taskExecutionId(), lease.taskExecutionId());
        assertEquals(fixture.workerId(), lease.workerId());
        assertEquals("ACTIVE", lease.status().name());

        var persisted = leaseRepository.findById(lease.id())
                .orElseThrow();

        assertEquals(lease.id(), persisted.id());
        assertEquals("ACTIVE", persisted.status());
    }

    @Test
    void shouldRenewLease() throws Exception {
        Fixture fixture = createFixture("RUNNING");

        WorkerLease acquired = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        Instant renewedAt = fixture.now().plusSeconds(5);

        WorkerLease renewed = leaseService.renew(
                acquired.id(),
                acquired.leaseToken(),
                renewedAt,
                Duration.ofSeconds(30)
        );

        assertEquals(acquired.id(), renewed.id());
        assertEquals(acquired.leaseToken(), renewed.leaseToken());
        assertEquals(1, renewed.version());
        assertEquals(renewedAt, renewed.lastRenewedAt());
        assertEquals(
                fixture.now().plusSeconds(35),
                renewed.expiresAt()
        );

        var persisted = leaseRepository.findById(acquired.id())
                .orElseThrow();

        assertEquals(1, persisted.version());
        assertEquals("ACTIVE", persisted.status());

        assertEquals(renewedAt, persisted.lastRenewedAt());

assertEquals(
        renewedAt.plusSeconds(30),
        persisted.expiresAt()
);

assertEquals(acquired.leaseToken(), persisted.leaseToken());
assertEquals(acquired.workerId(), persisted.workerId());
assertEquals(acquired.taskExecutionId(), persisted.taskExecutionId());
    }


       @Test
void shouldRejectRenewalAfterLeaseExpires() throws Exception {

    Fixture fixture = createFixture("RUNNING");

    WorkerLease acquired = leaseService.acquire(
            fixture.taskExecutionId(),
            fixture.workerId(),
            fixture.now(),
            Duration.ofSeconds(30)
    );

    Instant expirationTime = fixture.now().plusSeconds(30);

    leaseService.expire(
            acquired.id(),
            expirationTime
    );

    assertThrows(
            IllegalStateException.class,
            () -> leaseService.renew(
                    acquired.id(),
                    acquired.leaseToken(),
                    expirationTime.plusSeconds(1),
                    Duration.ofSeconds(30)
            )
    );

    var persisted = leaseRepository.findById(acquired.id())
            .orElseThrow();

    assertEquals("EXPIRED", persisted.status());
    assertEquals(1, persisted.version());
    assertEquals(
            fixture.now().plusSeconds(30),
            persisted.expiresAt()
    );
}


    @Test
void shouldRejectRenewalAfterLeaseIsReleased() throws Exception {

    Fixture fixture = createFixture("RUNNING");

    WorkerLease acquired = leaseService.acquire(
            fixture.taskExecutionId(),
            fixture.workerId(),
            fixture.now(),
            Duration.ofSeconds(30)
    );

    leaseService.release(
            acquired.id(),
            fixture.now().plusSeconds(5)
    );

    assertThrows(
            IllegalStateException.class,
            () -> leaseService.renew(
                    acquired.id(),
                    acquired.leaseToken(),
                    fixture.now().plusSeconds(10),
                    Duration.ofSeconds(30)
            )
    );

    var persisted = leaseRepository.findById(acquired.id())
            .orElseThrow();

    assertEquals("RELEASED", persisted.status());
    assertEquals(1, persisted.version());
}


    @Test
    void shouldRejectRenewalWithInvalidToken() throws Exception {
        Fixture fixture = createFixture("READY");

        WorkerLease acquired = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> leaseService.renew(
                        acquired.id(),
                        UUID.randomUUID(),
                        fixture.now().plusSeconds(5),
                        Duration.ofSeconds(30)
                )
        );

        var persisted = leaseRepository.findById(acquired.id())
                .orElseThrow();

        assertEquals(0, persisted.version());
    }

    @Test
    void shouldReleaseLease() throws Exception {
        Fixture fixture = createFixture("RUNNING");

        WorkerLease acquired = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        WorkerLease released = leaseService.release(
                acquired.id(),
                fixture.now().plusSeconds(5)
        );

        assertEquals("RELEASED", released.status().name());
        assertEquals(1, released.version());

        assertTrue(
                leaseService.findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isEmpty()
        );

        var persisted = leaseRepository.findById(acquired.id())
                .orElseThrow();

        assertEquals("RELEASED", persisted.status());
    }

    @Test
    void shouldExpireLease() throws Exception {
        Fixture fixture = createFixture("RUNNING");

        WorkerLease acquired = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        WorkerLease expired = leaseService.expire(
                acquired.id(),
                fixture.now().plusSeconds(30)
        );

        assertEquals("EXPIRED", expired.status().name());
        assertEquals(1, expired.version());

        var persisted = leaseRepository.findById(acquired.id())
                .orElseThrow();

        assertEquals("EXPIRED", persisted.status());
    }

    @Test
    void shouldRejectSecondActiveLeaseForSameTask()
            throws Exception {

        Fixture fixture = createFixture("READY");

        leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        assertThrows(
                WorkerLeaseService.LeaseAcquisitionConflictException.class,
                () -> leaseService.acquire(
                        fixture.taskExecutionId(),
                        fixture.workerId(),
                        fixture.now().plusSeconds(5),
                        Duration.ofSeconds(30)
                )
        );
    }

    @Test
    void shouldReplaceExpiredLease() throws Exception {
        Fixture fixture = createFixture("RUNNING");

        WorkerLease first = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        Instant replacementTime = fixture.now().plusSeconds(31);

        WorkerLease second = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                replacementTime,
                Duration.ofSeconds(30)
        );

        assertNotEquals(first.id(), second.id());

        var oldLease = leaseRepository.findById(first.id())
                .orElseThrow();

        assertEquals("EXPIRED", oldLease.status());

        var activeLease = leaseService
                .findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                )
                .orElseThrow();

        assertEquals(second.id(), activeLease.id());
    }

    @Test
    void shouldRejectLeaseForStoppedWorker() throws Exception {
        Fixture fixture = createFixture("READY");

        Worker stoppedWorker = Worker.register(
                "stopped-worker-" + UUID.randomUUID(),
                "localhost",
                fixture.now()
        ).stop();

        workerRepository.save(
                WorkerMapper.toData(stoppedWorker)
        );

        createdWorkerIds.add(stoppedWorker.id());

        assertThrows(
                IllegalStateException.class,
                () -> leaseService.acquire(
                        fixture.taskExecutionId(),
                        stoppedWorker.id(),
                        fixture.now(),
                        Duration.ofSeconds(30)
                )
        );
    }

    @Test
    void shouldRejectLeaseForPendingTask() throws Exception {
        Fixture fixture = createFixture("PENDING");

        assertThrows(
                IllegalStateException.class,
                () -> leaseService.acquire(
                        fixture.taskExecutionId(),
                        fixture.workerId(),
                        fixture.now(),
                        Duration.ofSeconds(30)
                )
        );
    }

    @Test
    void shouldFindActiveLeaseForTask() throws Exception {
        Fixture fixture = createFixture("READY");

        WorkerLease acquired = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        WorkerLease found = leaseService
                .findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                )
                .orElseThrow();

        assertEquals(acquired.id(), found.id());
    }

    @Test
    void shouldRejectUnknownLease() {
        assertThrows(
                WorkerLeaseService.LeaseNotFoundException.class,
                () -> leaseService.release(
                        UUID.randomUUID(),
                        Instant.now()
                )
        );
    }

    // ---------------- RETRY DEADLINE TESTS ----------------

    @Test
    void shouldRejectLeaseAcquisitionBeforeRetryDeadline()
            throws Exception {

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        Instant retryDeadline = now.plusSeconds(60);

        Fixture fixture = createFixture("READY", retryDeadline);

        assertThrows(
                IllegalStateException.class,
                () -> leaseService.acquire(
                        fixture.taskExecutionId(),
                        fixture.workerId(),
                        now,
                        Duration.ofSeconds(30)
                )
        );

        assertTrue(
                leaseService.findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isEmpty(),
                "Rejected acquisition must not create a lease"
        );
    }

    @Test
    void shouldAllowLeaseAcquisitionExactlyAtRetryDeadline()
            throws Exception {

        Instant retryDeadline = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        Fixture fixture = createFixture("READY", retryDeadline);

        WorkerLease lease = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                retryDeadline,
                Duration.ofSeconds(30)
        );

        assertEquals("ACTIVE", lease.status().name());

        assertTrue(
                leaseService.findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                ).isPresent()
        );
    }

    @Test
    void shouldAllowLeaseAcquisitionAfterRetryDeadline()
            throws Exception {

        Instant retryDeadline = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        Fixture fixture = createFixture("READY", retryDeadline);

        Instant acquisitionTime = retryDeadline.plusSeconds(10);

        WorkerLease lease = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                acquisitionTime,
                Duration.ofSeconds(30)
        );

        assertEquals("ACTIVE", lease.status().name());
        assertEquals(acquisitionTime, lease.acquiredAt());
    }

    @Test
    void shouldAllowLeaseAcquisitionWhenRetryDeadlineIsNull()
            throws Exception {

        Fixture fixture = createFixture("READY");

        WorkerLease lease = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        assertEquals("ACTIVE", lease.status().name());
        assertEquals(fixture.taskExecutionId(), lease.taskExecutionId());
    }
     

@Test
void shouldAllowOnlyOneConcurrentLeaseAcquisition()
        throws Exception {

    Fixture fixture = createFixture("READY");

    // Register a second active worker.
    Worker secondWorker = Worker.register(
            "concurrent-worker-" + UUID.randomUUID(),
            "localhost",
            fixture.now()
    );
    
    createdWorkerIds.add(secondWorker.id());

    workerRepository.save(WorkerMapper.toData(secondWorker));

    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch start = new CountDownLatch(1);

    ExecutorService executor = Executors.newFixedThreadPool(2);

    try {
        Future<Boolean> firstResult = executor.submit(() -> {
            ready.countDown();
            start.await();

            try {
                leaseService.acquire(
                        fixture.taskExecutionId(),
                        fixture.workerId(),
                        fixture.now(),
                        Duration.ofSeconds(30)
                );
                return true;
            } catch (WorkerLeaseService.LeaseAcquisitionConflictException e) {
                return false;
            }
        });

        Future<Boolean> secondResult = executor.submit(() -> {
            ready.countDown();
            start.await();

            try {
                leaseService.acquire(
                        fixture.taskExecutionId(),
                        secondWorker.id(),
                        fixture.now(),
                        Duration.ofSeconds(30)
                );
                return true;
            } catch (WorkerLeaseService.LeaseAcquisitionConflictException e) {
                return false;
            }
        });

        // Ensure both threads are waiting before releasing them.
        assertTrue(
                ready.await(10, TimeUnit.SECONDS),
                "Both workers should be ready to acquire the lease"
        );

        // Release both workers simultaneously.
        start.countDown();

        boolean firstAcquired = firstResult.get(20, TimeUnit.SECONDS);
        boolean secondAcquired = secondResult.get(20, TimeUnit.SECONDS);

        // Exactly one worker must succeed.
        assertNotEquals(
                firstAcquired,
                secondAcquired,
                "Exactly one worker should acquire the lease"
        );

        // The task must have exactly one active lease.
        WorkerLease activeLease = leaseService
                .findActiveByTaskExecutionId(fixture.taskExecutionId())
                .orElseThrow();

        assertEquals("ACTIVE", activeLease.status().name());

        assertTrue(
                activeLease.workerId().equals(fixture.workerId())
                        || activeLease.workerId().equals(secondWorker.id()),
                "The active lease must belong to one of the competing workers"
        );

    } finally {
        start.countDown();
        executor.shutdownNow();
    }
}

   
// ---------------- TEST FIXTURES ----------------

    private Fixture createFixture(String taskStatus)
            throws Exception {
        return createFixture(taskStatus, null);
    }

    private Fixture createFixture(
            String taskStatus,
            Instant nextRetryAt
    ) throws Exception {

        Instant now = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        "lease-service-workflow-" + UUID.randomUUID(),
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
        
        createdWorkflowIds.add(workflowExecutionId);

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

        taskRepository.save(task);

        Worker worker = Worker.register(
                "lease-service-worker-" + UUID.randomUUID(),
                "localhost",
                now
        );

        workerRepository.save(WorkerMapper.toData(worker));
        
        createdWorkerIds.add(worker.id());
        
        return new Fixture(
                taskExecutionId,
                worker.id(),
                now
        );
    }

    private record Fixture(
            UUID taskExecutionId,
            UUID workerId,
            Instant now
    ) {
    }
}
