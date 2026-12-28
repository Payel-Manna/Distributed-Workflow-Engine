
package com.workflow.persistence.service;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerMapper;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.worker.model.Worker;
import com.workflow.worker.monitor.WorkerLivenessMonitor;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class WorkerLivenessMonitorIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;
    private PostgresWorkerRepository repository;
    private WorkerRegistryService registryService;
    private final Set<UUID> createdWorkerIds = new HashSet<>();
    @BeforeEach
    void setUp() throws Exception {
        DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        repository = new PostgresWorkerRepository(connectionFactory);

        registryService = new WorkerRegistryService(
                repository,
                Duration.ofSeconds(30)
        );

        // Isolate this test from workers created by previous tests.
      
        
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
void shouldDetectUnhealthyWorkersUsingPostgres()
        throws Exception {

    Instant now = Instant.now();

    Clock clock = Clock.fixed(now, ZoneOffset.UTC);

    Worker staleWorker = Worker.register(
            "stale-worker-" + java.util.UUID.randomUUID(),
            "localhost",
            now.minusSeconds(31)
    );

    repository.save(WorkerMapper.toData(staleWorker));
    createdWorkerIds.add(staleWorker.id());
    
    List<Worker> detectedWorkers =
            new CopyOnWriteArrayList<>();

    WorkerLivenessMonitor monitor =
            WorkerLivenessMonitorFactory.create(
                    registryService,
                    1000,
                    detectedWorkers::add,
                    clock
            );

    try {
        monitor.checkNow();

        assertTrue(
                detectedWorkers.stream()
                        .anyMatch(worker ->
                                worker.id().equals(staleWorker.id())
                        ),
                "The monitor should detect the stale worker"
        );

    } finally {
        monitor.close();
    }
}
}