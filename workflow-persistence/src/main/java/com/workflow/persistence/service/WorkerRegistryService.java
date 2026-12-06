
package com.workflow.persistence.service;

import com.workflow.persistence.mapper.WorkerMapper;
import com.workflow.persistence.model.WorkerData;
import com.workflow.persistence.repository.WorkerRepository;
import com.workflow.worker.model.Worker;
import com.workflow.worker.model.WorkerHealth;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public class WorkerRegistryService {

    private final WorkerRepository workerRepository;
    private final Duration heartbeatTimeout;

    public WorkerRegistryService(
            WorkerRepository workerRepository,
            Duration heartbeatTimeout
    ) {
        this.workerRepository = Objects.requireNonNull(
                workerRepository,
                "Worker repository cannot be null"
        );

        this.heartbeatTimeout = Objects.requireNonNull(
                heartbeatTimeout,
                "Heartbeat timeout cannot be null"
        );

        if (heartbeatTimeout.isZero() || heartbeatTimeout.isNegative()) {
            throw new IllegalArgumentException(
                    "Heartbeat timeout must be positive"
            );
        }
    }

    public Worker register(String workerName, String hostname)
            throws SQLException {

        Worker worker = Worker.register(
                workerName,
                hostname,
                Instant.now()
        );

        workerRepository.save(WorkerMapper.toData(worker));

        return worker;
    }

    public Worker heartbeat(UUID workerId, Instant heartbeatAt)
            throws SQLException {

        Objects.requireNonNull(workerId, "Worker ID cannot be null");
        Objects.requireNonNull(heartbeatAt, "Heartbeat time cannot be null");

        Worker current = findRequired(workerId);

        Worker updated = current.heartbeat(heartbeatAt);

        boolean success = workerRepository.update(
                WorkerMapper.toData(updated),
                current.version()
        );

        if (!success) {
            throw new WorkerConcurrencyException(
                    "Worker was concurrently modified: " + workerId
            );
        }

        return updated;
    }

    public Worker stop(UUID workerId) throws SQLException {
        Objects.requireNonNull(workerId, "Worker ID cannot be null");

        Worker current = findRequired(workerId);
        Worker stopped = current.stop();

        if (stopped == current) {
            return current;
        }

        boolean success = workerRepository.update(
                WorkerMapper.toData(stopped),
                current.version()
        );

        if (!success) {
            throw new WorkerConcurrencyException(
                    "Worker was concurrently modified: " + workerId
            );
        }

        return stopped;
    }

    public Optional<Worker> findById(UUID workerId)
            throws SQLException {

        return workerRepository.findById(workerId)
                .map(WorkerMapper::toDomain);
    }

    public List<Worker> findActiveWorkers() throws SQLException {
        return workerRepository.findAllActive()
                .stream()
                .map(WorkerMapper::toDomain)
                .toList();
    }

    public WorkerHealth getHealth(UUID workerId, Instant now)
            throws SQLException {

        Worker worker = findRequired(workerId);

        return worker.healthAt(now, heartbeatTimeout);
    }

    private Worker findRequired(UUID workerId) throws SQLException {
        return workerRepository.findById(workerId)
                .map(WorkerMapper::toDomain)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Worker not found: " + workerId
                ));
    }

    public List<Worker> findUnhealthyWorkers(Instant now)
        throws SQLException {

    Objects.requireNonNull(now, "Current time cannot be null");

    return workerRepository.findAllActive()
            .stream()
            .map(WorkerMapper::toDomain)
            .filter(worker ->
                    worker.healthAt(now, heartbeatTimeout)
                            == WorkerHealth.UNHEALTHY
            )
            .toList();
}
}
