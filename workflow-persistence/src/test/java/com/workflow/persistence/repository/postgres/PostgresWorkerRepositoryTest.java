
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.WorkerData;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PostgresWorkerRepositoryTest {

    private PostgresWorkerRepository repository;
    private DatabaseConnectionFactory connectionFactory;

    @BeforeEach
    void setUp() {
        DatabaseMigrator.migrate();

        DatabaseConnectionFactory connectionFactory =
                new DatabaseConnectionFactory(
                        DatabaseConfig.fromEnvironment()
                );

        connectionFactory = new DatabaseConnectionFactory(
        DatabaseConfig.fromEnvironment()
        );

       repository = new PostgresWorkerRepository(connectionFactory);
        
    }

       @AfterEach
       void tearDown() {
          if (connectionFactory != null) {
              connectionFactory.close();
         }
        }

    @Test
    void shouldSaveAndFindWorker() throws Exception {
        Instant now = postgresPrecision(Instant.now());

        WorkerData worker = createWorker(
                UUID.randomUUID(),
                "worker-1",
                "localhost",
                "ACTIVE",
                now,
                now,
                0
        );

        repository.save(worker);

        WorkerData found = repository.findById(worker.id())
                .orElseThrow();

        assertEquals(worker.id(), found.id());
        assertEquals("worker-1", found.workerName());
        assertEquals("localhost", found.hostname());
        assertEquals("ACTIVE", found.status());
        assertEquals(now, found.registeredAt());
        assertEquals(now, found.lastHeartbeatAt());
        assertEquals(0, found.version());
    }

    @Test
    void shouldListOnlyActiveWorkers() throws Exception {
        Instant now = postgresPrecision(Instant.now());

        WorkerData activeWorker = createWorker(
                UUID.randomUUID(),
                "active-worker",
                "host-1",
                "ACTIVE",
                now,
                now,
                0
        );

        WorkerData stoppedWorker = createWorker(
                UUID.randomUUID(),
                "stopped-worker",
                "host-2",
                "STOPPED",
                now,
                now,
                0
        );

        repository.save(activeWorker);
        repository.save(stoppedWorker);

        var activeWorkers = repository.findAllActive();

        assertTrue(activeWorkers.stream()
                .anyMatch(worker -> worker.id().equals(activeWorker.id())));

        assertFalse(activeWorkers.stream()
                .anyMatch(worker -> worker.id().equals(stoppedWorker.id())));
    }

    @Test
    void shouldUpdateWorkerAndIncrementVersion() throws Exception {
        Instant now = postgresPrecision(Instant.now());

        WorkerData worker = createWorker(
                UUID.randomUUID(),
                "worker-1",
                "localhost",
                "ACTIVE",
                now,
                now,
                0
        );

        repository.save(worker);

        Instant heartbeatAt = now.plusSeconds(10);

        WorkerData updated = createWorker(
                worker.id(),
                worker.workerName(),
                worker.hostname(),
                worker.status(),
                worker.registeredAt(),
                heartbeatAt,
                1
        );

        assertTrue(repository.update(updated, 0));

        WorkerData found = repository.findById(worker.id())
                .orElseThrow();

        assertEquals(heartbeatAt, found.lastHeartbeatAt());
        assertEquals(1, found.version());
    }

    @Test
    void shouldRejectUpdateWithStaleVersion() throws Exception {
        Instant now = postgresPrecision(Instant.now());

        WorkerData worker = createWorker(
                UUID.randomUUID(),
                "worker-1",
                "localhost",
                "ACTIVE",
                now,
                now,
                0
        );

        repository.save(worker);

        WorkerData firstUpdate = createWorker(
                worker.id(),
                worker.workerName(),
                worker.hostname(),
                worker.status(),
                worker.registeredAt(),
                now.plusSeconds(10),
                1
        );

        WorkerData staleUpdate = createWorker(
                worker.id(),
                worker.workerName(),
                worker.hostname(),
                worker.status(),
                worker.registeredAt(),
                now.plusSeconds(20),
                1
        );

        assertTrue(repository.update(firstUpdate, 0));
        assertFalse(repository.update(staleUpdate, 0));

        WorkerData found = repository.findById(worker.id())
                .orElseThrow();

        assertEquals(now.plusSeconds(10), found.lastHeartbeatAt());
        assertEquals(1, found.version());
    }

    @Test
    void shouldStopWorker() throws Exception {
        Instant now = postgresPrecision(Instant.now());

        WorkerData worker = createWorker(
                UUID.randomUUID(),
                "worker-1",
                "localhost",
                "ACTIVE",
                now,
                now,
                0
        );

        repository.save(worker);

        WorkerData stopped = createWorker(
                worker.id(),
                worker.workerName(),
                worker.hostname(),
                "STOPPED",
                worker.registeredAt(),
                worker.lastHeartbeatAt(),
                1
        );

        assertTrue(repository.update(stopped, 0));

        assertEquals(
                "STOPPED",
                repository.findById(worker.id())
                        .orElseThrow()
                        .status()
        );

        assertFalse(repository.findAllActive().stream()
                .anyMatch(candidate -> candidate.id().equals(worker.id())));
    }

    private static WorkerData createWorker(
            UUID id,
            String name,
            String hostname,
            String status,
            Instant registeredAt,
            Instant lastHeartbeatAt,
            long version
    ) {
        return new WorkerData(
                id,
                name,
                hostname,
                status,
                registeredAt,
                lastHeartbeatAt,
                version
        );
    }

    private static Instant postgresPrecision(Instant instant) {
        return instant.truncatedTo(ChronoUnit.MICROS);
    }
}
