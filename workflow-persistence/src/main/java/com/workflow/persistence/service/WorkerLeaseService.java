
package com.workflow.persistence.service;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerLeaseMapper;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkerData;
import com.workflow.persistence.model.WorkerLeaseData;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.repository.WorkerRepository;
import com.workflow.worker.model.WorkerLease;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public class WorkerLeaseService {

    private final WorkerLeaseRepository leaseRepository;
    private final WorkerRepository workerRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final DatabaseConnectionFactory connectionFactory;

    public WorkerLeaseService(
            WorkerLeaseRepository leaseRepository,
            WorkerRepository workerRepository,
            TaskExecutionRepository taskExecutionRepository,
            DatabaseConnectionFactory connectionFactory
    ) {
        this.leaseRepository = Objects.requireNonNull(leaseRepository);
        this.workerRepository = Objects.requireNonNull(workerRepository);
        this.taskExecutionRepository =
                Objects.requireNonNull(taskExecutionRepository);
        this.connectionFactory =
                Objects.requireNonNull(connectionFactory);
    }

    /**
     * Acquires a worker lease atomically.
     *
     * The task row is locked first, preventing concurrent workers
     * from acquiring a lease for the same task.
     *
     * Task eligibility, retry deadline, worker status, expiration
     * of an old lease, and insertion of the new lease are all
     * handled in one database transaction.
     */
   
    /**
 * Acquires a worker lease using its own database transaction.
 */
public WorkerLease acquire(
        UUID taskExecutionId,
        UUID workerId,
        Instant now,
        Duration leaseDuration
) throws SQLException {

    Objects.requireNonNull(taskExecutionId);
    Objects.requireNonNull(workerId);
    Objects.requireNonNull(now);
    Objects.requireNonNull(leaseDuration);

    try (Connection connection = connectionFactory.getConnection()) {

        connection.setAutoCommit(false);

        try {
            WorkerLease lease = acquire(
                    connection,
                    taskExecutionId,
                    workerId,
                    now,
                    leaseDuration
            );

            connection.commit();
            return lease;

        } catch (SQLException exception) {

            rollbackQuietly(connection, exception);

            if ("23505".equals(exception.getSQLState())) {
                throw new LeaseAcquisitionConflictException(
                        "Another worker acquired a lease for this task",
                        exception
                );
            }

            throw exception;

        } catch (RuntimeException exception) {

            rollbackQuietly(connection, exception);
            throw exception;
        }
    }
}

/**
 * Acquires a worker lease using a caller-managed transaction.
 *
 * Does not commit, rollback, or close the supplied connection.
 */
public WorkerLease acquire(
        Connection connection,
        UUID taskExecutionId,
        UUID workerId,
        Instant now,
        Duration leaseDuration
) throws SQLException {

    Objects.requireNonNull(connection);
    Objects.requireNonNull(taskExecutionId);
    Objects.requireNonNull(workerId);
    Objects.requireNonNull(now);
    Objects.requireNonNull(leaseDuration);

    // Step 1: Lock the task row.
    TaskExecutionData task = taskExecutionRepository
            .findByIdForUpdate(connection, taskExecutionId)
            .orElseThrow(() ->
                    new IllegalArgumentException(
                            "Task execution not found: " + taskExecutionId
                    )
            );

    // Step 2: Validate task status.
    if (!"READY".equals(task.status())
            && !"RUNNING".equals(task.status())) {

        throw new IllegalStateException(
                "Task is not eligible for a worker lease: "
                        + task.status()
        );
    }

    // Step 3: Enforce retry deadline.
    if (task.nextRetryAt() != null
            && task.nextRetryAt().isAfter(now)) {

        throw new IllegalStateException(
                "Task is not eligible for retry until "
                        + task.nextRetryAt()
        );
    }

    // Step 4: Lock and validate the worker row.
    WorkerData worker = workerRepository
            .findByIdForUpdate(connection, workerId)
            .orElseThrow(() ->
                    new IllegalArgumentException(
                            "Worker not found: " + workerId
                    )
            );

    if (!"ACTIVE".equals(worker.status())) {
        throw new IllegalStateException(
                "Cannot assign a lease to an inactive worker"
        );
    }

    // Step 5: Find an existing active lease.
    Optional<WorkerLeaseData> existing =
            leaseRepository.findActiveByTaskExecutionId(
                    connection,
                    taskExecutionId
            );

    if (existing.isPresent()) {

        WorkerLease current =
                WorkerLeaseMapper.toDomain(existing.get());

        if (!current.isExpiredAt(now)) {
            throw new LeaseAcquisitionConflictException(
                    "Task already has an active lease: "
                            + taskExecutionId
            );
        }

        // Expire the previous lease.
        WorkerLease expired = current.expire(now);

        boolean expiredSuccessfully =
                leaseRepository.update(
                        connection,
                        WorkerLeaseMapper.toData(expired),
                        current.version()
                );

        if (!expiredSuccessfully) {
            throw new LeaseConcurrencyException(
                    "Lease changed while attempting expiration: "
                            + current.id()
            );
        }
    }

    // Step 6: Create the new lease.
    WorkerLease newLease = WorkerLease.acquire(
            taskExecutionId,
            workerId,
            now,
            leaseDuration
    );

    // Step 7: Save using the caller's transaction.
    try {
        leaseRepository.save(
                connection,
                WorkerLeaseMapper.toData(newLease)
        );
    } catch (SQLException exception) {

        if ("23505".equals(exception.getSQLState())) {
            throw new LeaseAcquisitionConflictException(
                    "Another worker acquired a lease for this task",
                    exception
            );
        }

        throw exception;
    }

    // No commit here. The caller owns the transaction.
    return newLease;
}
    
/**
 * Renews a lease atomically.
 *
 * Lock ordering:
 * 1. Task execution row
 * 2. Worker lease row
 *
 * This matches the lock ordering used by crash recovery.
 */
public WorkerLease renew(
        UUID leaseId,
        UUID leaseToken,
        Instant now,
        Duration leaseDuration
) throws SQLException {

    Objects.requireNonNull(leaseId, "Lease ID cannot be null");
    Objects.requireNonNull(leaseToken, "Lease token cannot be null");
    Objects.requireNonNull(now, "Renewal time cannot be null");
    Objects.requireNonNull(leaseDuration, "Lease duration cannot be null");

    /*
     * Preliminary read obtains the task ID.
     * We re-read and lock the lease inside the transaction.
     */
    WorkerLeaseData initialLeaseData = leaseRepository.findById(leaseId)
            .orElseThrow(() ->
                    new LeaseNotFoundException(
                            "Lease not found: " + leaseId
                    )
            );

    UUID taskExecutionId = initialLeaseData.taskExecutionId();

    try (Connection connection = connectionFactory.getConnection()) {

        connection.setAutoCommit(false);

        try {
            // 1. Lock task first.
            TaskExecutionData task = taskExecutionRepository
                    .findByIdForUpdate(connection, taskExecutionId)
                    .orElseThrow(() ->
                            new IllegalStateException(
                                    "Task execution not found: "
                                            + taskExecutionId
                            )
                    );

            
// 2. Lock lease second.
WorkerLeaseData currentLeaseData = leaseRepository
        .findByIdForUpdate(connection, leaseId)
        .orElseThrow(() ->
                new LeaseNotFoundException(
                        "Lease not found: " + leaseId
                )
        );

WorkerLease current =
        WorkerLeaseMapper.toDomain(currentLeaseData);

// 3. Validate the lease token and renewal conditions first.
WorkerLease renewed = current.renew(
        leaseToken,
        now,
        leaseDuration
);

// 4. Verify that the task is still RUNNING.
if (!"RUNNING".equals(task.status())) {
    throw new IllegalStateException(
            "Cannot renew lease for task in status: "
                    + task.status()
    );
}


            // 5. Persist using optimistic version validation.
            boolean updated = leaseRepository.update(
                    connection,
                    WorkerLeaseMapper.toData(renewed),
                    current.version()
            );

            if (!updated) {
                throw new LeaseConcurrencyException(
                        "Lease was concurrently modified: " + leaseId
                );
            }

            connection.commit();

            return renewed;

        } catch (SQLException | RuntimeException exception) {

            rollbackQuietly(connection, exception);
            throw exception;
        }
    }
}

    public WorkerLease release(
            UUID leaseId,
            Instant now
    ) throws SQLException {

        WorkerLease current = findLease(leaseId);

        WorkerLease released = current.release(now);

        updateOrThrow(released, current.version());

        return released;
    }

    public WorkerLease expire(
            UUID leaseId,
            Instant now
    ) throws SQLException {

        WorkerLease current = findLease(leaseId);

        WorkerLease expired = current.expire(now);

        updateOrThrow(expired, current.version());

        return expired;
    }

    public Optional<WorkerLease> findActiveByTaskExecutionId(
            UUID taskExecutionId
    ) throws SQLException {

        return leaseRepository
                .findActiveByTaskExecutionId(taskExecutionId)
                .map(WorkerLeaseMapper::toDomain);
    }

    public List<WorkerLease> findExpiredActive(
            Instant now
    ) throws SQLException {

        return leaseRepository.findExpiredActive(now)
                .stream()
                .map(WorkerLeaseMapper::toDomain)
                .toList();
    }

    private WorkerLease findLease(UUID leaseId) throws SQLException {

        Objects.requireNonNull(leaseId);

        return leaseRepository.findById(leaseId)
                .map(WorkerLeaseMapper::toDomain)
                .orElseThrow(() ->
                        new LeaseNotFoundException(
                                "Lease not found: " + leaseId
                        )
                );
    }

    private void updateOrThrow(
            WorkerLease updated,
            long expectedVersion
    ) throws SQLException {

        boolean success = leaseRepository.update(
                WorkerLeaseMapper.toData(updated),
                expectedVersion
        );

        if (!success) {
            throw new LeaseConcurrencyException(
                    "Lease was concurrently modified: " + updated.id()
            );
        }
    }

    private static void rollbackQuietly(
            Connection connection,
            Throwable originalException
    ) {
        try {
            connection.rollback();
        } catch (SQLException rollbackException) {
            originalException.addSuppressed(rollbackException);
        }
    }

    public static class LeaseNotFoundException
            extends RuntimeException {

        public LeaseNotFoundException(String message) {
            super(message);
        }
    }

    public static class LeaseConcurrencyException
            extends RuntimeException {

        public LeaseConcurrencyException(String message) {
            super(message);
        }
    }

    public static class LeaseAcquisitionConflictException
            extends RuntimeException {

        public LeaseAcquisitionConflictException(String message) {
            super(message);
        }

        public LeaseAcquisitionConflictException(
                String message,
                Throwable cause
        ) {
            super(message, cause);
        }
    }
}
