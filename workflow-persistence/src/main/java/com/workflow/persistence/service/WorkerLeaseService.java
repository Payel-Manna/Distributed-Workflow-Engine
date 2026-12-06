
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
                // Step 1: Lock the task row.
                TaskExecutionData task = taskExecutionRepository
                        .findByIdForUpdate(connection, taskExecutionId)
                        .orElseThrow(() ->
                                new IllegalArgumentException(
                                        "Task execution not found: "
                                                + taskExecutionId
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
                // A task cannot be leased before nextRetryAt.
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

                // Step 5: Find the existing active lease.
                Optional<WorkerLeaseData> existing =
                        leaseRepository.findActiveByTaskExecutionId(
                                connection,
                                taskExecutionId
                        );

                if (existing.isPresent()) {

                    WorkerLease current =
                            WorkerLeaseMapper.toDomain(existing.get());

                    // Reject if the existing lease has not expired.
                    if (!current.isExpiredAt(now)) {
                        throw new LeaseAcquisitionConflictException(
                                "Task already has an active lease: "
                                        + taskExecutionId
                        );
                    }

                    // Step 6: Expire the old lease.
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

                // Step 7: Create the replacement lease.
                WorkerLease newLease = WorkerLease.acquire(
                        taskExecutionId,
                        workerId,
                        now,
                        leaseDuration
                );

                // Save using the same transaction connection.
                leaseRepository.save(
                        connection,
                        WorkerLeaseMapper.toData(newLease)
                );

                // Step 8: Commit everything together.
                connection.commit();

                return newLease;

            } catch (SQLException exception) {

                rollbackQuietly(connection, exception);

                // PostgreSQL unique constraint violation.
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

    public WorkerLease renew(
            UUID leaseId,
            UUID leaseToken,
            Instant now,
            Duration leaseDuration
    ) throws SQLException {

        WorkerLease current = findLease(leaseId);

        WorkerLease renewed = current.renew(
                leaseToken,
                now,
                leaseDuration
        );

        updateOrThrow(renewed, current.version());

        return renewed;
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
