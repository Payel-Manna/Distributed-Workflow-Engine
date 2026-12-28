
package com.workflow.persistence.service;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerMapper;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.repository.WorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.worker.model.Worker;
import com.workflow.worker.model.WorkerLease;
import com.workflow.worker.monitor.WorkerLeaseExpirationMonitor;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;

import java.util.HashSet;
import java.util.Set;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerLeaseExpirationMonitorIntegrationTest {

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
    void shouldExpireLeasesAutomaticallyUsingPostgres()
            throws Exception {

        Fixture fixture = createFixture();

        WorkerLease acquired = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        Instant expirationTime = fixture.now().plusSeconds(30);

        Clock clock = Clock.fixed(
                expirationTime.plusSeconds(1),
                ZoneOffset.UTC
        );

        WorkerLeaseExpirationMonitor monitor =
                WorkerLeaseExpirationMonitorFactory.create(
                        leaseService,
                        1000,
                        clock
                );

        try {
            monitor.checkNow();

            var persisted = leaseRepository.findById(acquired.id())
                    .orElseThrow();

            assertEquals("EXPIRED", persisted.status());
            assertEquals(1, persisted.version());

            assertTrue(
                    leaseService.findActiveByTaskExecutionId(
                            fixture.taskExecutionId()
                    ).isEmpty()
            );

        } finally {
            monitor.close();
        }
    }

    @Test
    void shouldNotExpireLeaseBeforeItsExpirationTime()
            throws Exception {

        Fixture fixture = createFixture();

        WorkerLease acquired = leaseService.acquire(
                fixture.taskExecutionId(),
                fixture.workerId(),
                fixture.now(),
                Duration.ofSeconds(30)
        );

        Clock clock = Clock.fixed(
                fixture.now().plusSeconds(10),
                ZoneOffset.UTC
        );

        WorkerLeaseExpirationMonitor monitor =
                WorkerLeaseExpirationMonitorFactory.create(
                        leaseService,
                        1000,
                        clock
                );

        try {
            monitor.checkNow();

            var persisted = leaseRepository.findById(acquired.id())
                    .orElseThrow();

            assertEquals("ACTIVE", persisted.status());
            assertEquals(0, persisted.version());

        } finally {
            monitor.close();
        }
    }

    private Fixture createFixture() throws Exception {
        Instant now = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        "lease-expiration-workflow-" + UUID.randomUUID(),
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
                "RUNNING",
                now,
                null,
                null,
                "{}",
                null,
                0
        );

        taskRepository.save(task);

        Worker worker = Worker.register(
                "lease-expiration-worker-" + UUID.randomUUID(),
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
