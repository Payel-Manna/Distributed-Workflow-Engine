
package com.workflow.persistence.service;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.worker.model.Worker;
import com.workflow.worker.model.WorkerHealth;
import com.workflow.worker.model.WorkerStatus;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import com.workflow.persistence.model.WorkerData;

import org.junit.jupiter.api.AfterEach;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRegistryServiceIntegrationTest {

    private WorkerRegistryService service;
    
    private DatabaseConnectionFactory connectionFactory;
    private final Set<UUID> createdWorkerIds = new HashSet<>();

    @BeforeEach
    void setUp() {
        DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
        DatabaseConfig.fromEnvironment()
      );
        PostgresWorkerRepository repository =
                new PostgresWorkerRepository(connectionFactory);

        service = new WorkerRegistryService(
                repository,
                Duration.ofSeconds(30)
        );
    }
    
    @AfterEach
void cleanUp() throws Exception {
    try {
        IntegrationTestCleanup.deleteFixtures(
                connectionFactory,
                Set.of(),
                createdWorkerIds
        );
    } finally {
        if (connectionFactory != null) {
            connectionFactory.close();
        }
    }
}

    @Test
    void shouldRegisterAndRetrieveWorker() throws Exception {
        Worker registered = service.register(
                "worker-test-1",
                "localhost"
        );
        
        createdWorkerIds.add(registered.id());

        Worker found = service.findById(registered.id())
                .orElseThrow();

        assertEquals(registered.id(), found.id());
        assertEquals("worker-test-1", found.workerName());
        assertEquals("localhost", found.hostname());
        assertEquals(WorkerStatus.ACTIVE, found.status());
        assertEquals(0, found.version());
    }

    @Test
    void shouldPersistHeartbeatAndIncrementVersion()
            throws Exception {

        Worker registered = service.register(
                "worker-test-2",
                "localhost"
        );
        
        createdWorkerIds.add(registered.id());
        
        Instant heartbeatAt = postgresPrecision(
                registered.registeredAt().plusSeconds(5)
        );

        Worker updated = service.heartbeat(
                registered.id(),
                heartbeatAt
        );

        Worker found = service.findById(registered.id())
                .orElseThrow();

        assertEquals(1, updated.version());
        assertEquals(1, found.version());
        assertEquals(heartbeatAt, found.lastHeartbeatAt());
        assertEquals(WorkerStatus.ACTIVE, found.status());
    }

    @Test
    void shouldStopWorkerAndRemoveItFromActiveRegistry()
            throws Exception {

        Worker registered = service.register(
                "worker-test-3",
                "localhost"
        );
        createdWorkerIds.add(registered.id());

        Worker stopped = service.stop(registered.id());

        assertEquals(WorkerStatus.STOPPED, stopped.status());
        assertEquals(1, stopped.version());

        Worker found = service.findById(registered.id())
                .orElseThrow();

        assertEquals(WorkerStatus.STOPPED, found.status());
        assertTrue(
                service.findActiveWorkers()
                        .stream()
                        .noneMatch(worker ->
                                worker.id().equals(registered.id())
                        )
        );
    }

    @Test
    void shouldCalculateWorkerHealth()
            throws Exception {

        Worker registered = service.register(
                "worker-test-4",
                "localhost"
        );
        createdWorkerIds.add(registered.id());

        Instant healthyTime =
                registered.registeredAt().plusSeconds(10);

        Instant unhealthyTime =
                registered.registeredAt().plusSeconds(31);

        assertEquals(
                WorkerHealth.HEALTHY,
                service.getHealth(registered.id(), healthyTime)
        );

        assertEquals(
                WorkerHealth.UNHEALTHY,
                service.getHealth(registered.id(), unhealthyTime)
        );
    }

    @Test
    void shouldRejectHeartbeatForStoppedWorker()
            throws Exception {

        Worker registered = service.register(
                "worker-test-5",
                "localhost"
        );
        createdWorkerIds.add(registered.id());
        service.stop(registered.id());

        Instant heartbeatAt = postgresPrecision(
                registered.registeredAt().plusSeconds(5)
        );

        assertThrows(
                IllegalStateException.class,
                () -> service.heartbeat(
                        registered.id(),
                        heartbeatAt
                )
        );
    }

    @Test
    void shouldRejectOperationsForUnknownWorker() {
        UUID unknownWorkerId = UUID.randomUUID();

        assertThrows(
                IllegalArgumentException.class,
                () -> service.stop(unknownWorkerId)
        );
    }

    private static Instant postgresPrecision(Instant instant) {
        return instant.truncatedTo(ChronoUnit.MICROS);
    }

 
@Test
void shouldFindUnhealthyWorkers() throws Exception {
    Worker healthyWorker = service.register(
            "healthy-worker",
            "localhost"
    );
    createdWorkerIds.add(healthyWorker.id());

    Worker unhealthyWorker = service.register(
            "unhealthy-worker",
            "localhost"
    );
    createdWorkerIds.add(unhealthyWorker.id());

    Instant now = unhealthyWorker.registeredAt()
            .plusSeconds(31);

    // Keep the healthy worker's heartbeat recent.
    service.heartbeat(
            healthyWorker.id(),
            postgresPrecision(now.minusSeconds(10))
    );

    var unhealthyWorkers = service.findUnhealthyWorkers(now);

    assertTrue(
            unhealthyWorkers.stream()
                    .anyMatch(worker ->
                            worker.id().equals(unhealthyWorker.id())
                    )
    );

    assertFalse(
            unhealthyWorkers.stream()
                    .anyMatch(worker ->
                            worker.id().equals(healthyWorker.id())
                    )
    );
}
  

@Test
void shouldNotIncludeStoppedWorkersInUnhealthyWorkers()
        throws Exception {

    Worker worker = service.register(
            "stopped-worker",
            "localhost"
    );
    createdWorkerIds.add(worker.id());

    service.stop(worker.id());

    Instant now = worker.registeredAt().plusSeconds(60);

    var unhealthyWorkers = service.findUnhealthyWorkers(now);

    assertFalse(
            unhealthyWorkers.stream()
                    .anyMatch(candidate ->
                            candidate.id().equals(worker.id())
                    )
    );
}
}
