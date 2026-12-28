
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerLeaseMapper;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkerLeaseData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.worker.model.Worker;
import com.workflow.persistence.mapper.WorkerMapper;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PostgresWorkerLeaseRepositoryTest {

    private DatabaseConnectionFactory connectionFactory;
    private WorkerLeaseRepository repository;
    
    @AfterEach
void tearDown() throws Exception {
    if (connectionFactory == null) {
        return;
    }
    try (var connection = connectionFactory.getConnection()) {
        // Workflow deletion cascades to tasks and leases; workers go last.
        for (UUID id : createdWorkflowIds) {
            delete(connection, "DELETE FROM workflow_executions WHERE id = ?", id);
        }
        for (UUID id : createdWorkerIds) {
            delete(connection, "DELETE FROM workers WHERE id = ?", id);
        }
    } finally {
        connectionFactory.close();
    }
}

    private final java.util.List<UUID> createdWorkflowIds = new java.util.ArrayList<>();
    private final java.util.List<UUID> createdWorkerIds = new java.util.ArrayList<>();

    private static void delete(java.sql.Connection connection, String sql, UUID id)
            throws java.sql.SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statement.setObject(1, id);
            statement.executeUpdate();
        }
    }
    @BeforeEach
    void setUp() {
        DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        repository = new PostgresWorkerLeaseRepository(
                connectionFactory
        );
    }

    @Test
    void shouldSaveAndFindLease() throws Exception {
        Fixture fixture = createFixture();

        var lease = com.workflow.worker.model.WorkerLease.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        repository.save(WorkerLeaseMapper.toData(lease));

        WorkerLeaseData found = repository.findById(lease.id())
                .orElseThrow();

        assertEquals(lease.id(), found.id());
        assertEquals(fixture.taskExecutionId(), found.taskExecutionId());
        assertEquals(fixture.workerId(), found.workerId());
        assertEquals(lease.leaseToken(), found.leaseToken());
        assertEquals("ACTIVE", found.status());
        assertEquals(fixture.now(), found.acquiredAt());
        assertEquals(0, found.version());
    }

    @Test
    void shouldFindActiveLeaseByTaskExecutionId()
            throws Exception {

        Fixture fixture = createFixture();

        var lease = com.workflow.worker.model.WorkerLease.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        repository.save(WorkerLeaseMapper.toData(lease));

        WorkerLeaseData found = repository
                .findActiveByTaskExecutionId(
                        fixture.taskExecutionId()
                )
                .orElseThrow();

        assertEquals(lease.id(), found.id());
        assertEquals("ACTIVE", found.status());
    }

    @Test
void shouldFindExpiredActiveLeases() throws Exception {
    Fixture fixture = createFixture();

    Instant acquiredAt = fixture.now().minusSeconds(60);

    var lease = com.workflow.worker.model.WorkerLease.acquire(
            fixture.taskExecutionId(),
            fixture.workerId(),
            acquiredAt,
            Duration.ofSeconds(30)
    );

    repository.save(WorkerLeaseMapper.toData(lease));

    var expiredLeases = repository.findExpiredActive(
            fixture.now()
    );

    assertTrue(
            expiredLeases.stream()
                    .anyMatch(found -> found.id().equals(lease.id())),
            "The repository should return the lease created by this test"
    );

    var foundLease = expiredLeases.stream()
            .filter(found -> found.id().equals(lease.id()))
            .findFirst()
            .orElseThrow();

    assertEquals("ACTIVE", foundLease.status());
}

    @Test
    void shouldUpdateLeaseAndIncrementVersion()
            throws Exception {

        Fixture fixture = createFixture();

        var lease = com.workflow.worker.model.WorkerLease.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        repository.save(WorkerLeaseMapper.toData(lease));

        var renewed = lease.renew(
                lease.leaseToken(),
                fixture.now().plusSeconds(5),
                Duration.ofSeconds(30)
        );

        boolean updated = repository.update(
                WorkerLeaseMapper.toData(renewed),
                lease.version()
        );

        assertTrue(updated);

        WorkerLeaseData found = repository.findById(lease.id())
                .orElseThrow();

        assertEquals(1, found.version());
        assertEquals(
                fixture.now().plusSeconds(5),
                found.lastRenewedAt()
        );
        assertEquals(
                fixture.now().plusSeconds(35),
                found.expiresAt()
        );
    }

    @Test
    void shouldRejectStaleVersionUpdate() throws Exception {
        Fixture fixture = createFixture();

        var lease = com.workflow.worker.model.WorkerLease.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        repository.save(WorkerLeaseMapper.toData(lease));

        var renewed = lease.renew(
                lease.leaseToken(),
                fixture.now().plusSeconds(5),
                Duration.ofSeconds(30)
        );

        assertTrue(
                repository.update(
                        WorkerLeaseMapper.toData(renewed),
                        lease.version()
                )
        );

        boolean staleUpdate = repository.update(
                WorkerLeaseMapper.toData(lease),
                lease.version()
        );

        assertFalse(staleUpdate);

        WorkerLeaseData found = repository.findById(lease.id())
                .orElseThrow();

        assertEquals(1, found.version());
    }

    @Test
    void shouldPreventTwoActiveLeasesForSameTask()
            throws Exception {

        Fixture fixture = createFixture();

        var firstLease = com.workflow.worker.model.WorkerLease.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        repository.save(WorkerLeaseMapper.toData(firstLease));

        var secondLease = com.workflow.worker.model.WorkerLease.acquire(
                fixture.taskExecutionId(),
                UUID.randomUUID(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        assertThrows(
                SQLException.class,
                () -> repository.save(
                        WorkerLeaseMapper.toData(secondLease)
                )
        );
    }

    @Test
    void shouldAllowNewLeaseAfterPreviousLeaseIsReleased()
            throws Exception {

        Fixture fixture = createFixture();

        var firstLease = com.workflow.worker.model.WorkerLease.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        repository.save(WorkerLeaseMapper.toData(firstLease));

        var released = firstLease.release(
                fixture.now().plusSeconds(5)
        );

        assertTrue(
                repository.update(
                        WorkerLeaseMapper.toData(released),
                        firstLease.version()
                )
        );

        Worker secondWorker = Worker.register(
        "lease-test-worker-2",
        "localhost",
        fixture.now()
);

new PostgresWorkerRepository(connectionFactory)
        .save(WorkerMapper.toData(secondWorker));
createdWorkerIds.add(secondWorker.id());

var secondLease = com.workflow.worker.model.WorkerLease.acquire(
        fixture.taskExecutionId(),
        secondWorker.id(),
        fixture.now().plusSeconds(6),
        Duration.ofSeconds(30)
);

        assertDoesNotThrow(
                () -> repository.save(
                        WorkerLeaseMapper.toData(secondLease)
                )
        );

        var active = repository.findActiveByTaskExecutionId(
                fixture.taskExecutionId()
        ).orElseThrow();

        assertEquals(secondLease.id(), active.id());
    }

    private Fixture createFixture() throws Exception {
        Instant now = postgresPrecision(Instant.now());

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        "lease-test-workflow",
                        "CREATED",
                        "{}",
                        now,
                        null,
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
                "lease-test-task",
                "PENDING",
                null,
                null,
                null,
                "{}",
                null,
                0
        );

        new PostgresTaskExecutionRepository(connectionFactory)
                .save(task);

        Worker worker = Worker.register(
                "lease-test-worker",
                "localhost",
                now
        );

        new PostgresWorkerRepository(connectionFactory)
                .save(WorkerMapper.toData(worker));
        createdWorkerIds.add(worker.id());

        return new Fixture(
                taskExecutionId,
                worker.id(),
                now
        );
    }

    private static Instant postgresPrecision(Instant instant) {
        return instant.truncatedTo(ChronoUnit.MICROS);
    }

    private record Fixture(
            UUID taskExecutionId,
            UUID workerId,
            Instant now
    ) {
    }
}
