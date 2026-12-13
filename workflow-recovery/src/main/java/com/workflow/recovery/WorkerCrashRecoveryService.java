
package com.workflow.recovery;

import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerLeaseMapper;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.model.WorkerLeaseData;
import com.workflow.persistence.repository.TaskAttemptRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.worker.model.WorkerLease;
import com.workflow.observability.WorkflowMetrics;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class WorkerCrashRecoveryService {

    private static final String RECOVERY_ERROR =
            "Worker lease expired before task completion";

    private final DatabaseConnectionFactory connectionFactory;
    private final WorkerLeaseRepository leaseRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskAttemptRepository attemptRepository;
    private final WorkflowExecutionRepository workflowExecutionRepository;
    private final WorkflowDefinitionSerializer definitionSerializer;
    private final WorkflowMetrics metrics;
    
    private static final Logger LOGGER =
        Logger.getLogger(WorkerCrashRecoveryService.class.getName());
        
   public WorkerCrashRecoveryService(
        DatabaseConnectionFactory connectionFactory,
        WorkerLeaseRepository leaseRepository,
        TaskExecutionRepository taskExecutionRepository,
        TaskAttemptRepository attemptRepository,
        WorkflowExecutionRepository workflowExecutionRepository,
        WorkflowDefinitionSerializer definitionSerializer
) {
    this(
            connectionFactory,
            leaseRepository,
            taskExecutionRepository,
            attemptRepository,
            workflowExecutionRepository,
            definitionSerializer,
            null
    );
}
    public WorkerCrashRecoveryService(
        DatabaseConnectionFactory connectionFactory,
        WorkerLeaseRepository leaseRepository,
        TaskExecutionRepository taskExecutionRepository,
        TaskAttemptRepository attemptRepository,
        WorkflowExecutionRepository workflowExecutionRepository,
        WorkflowDefinitionSerializer definitionSerializer,
        WorkflowMetrics metrics
) {
    this.connectionFactory = Objects.requireNonNull(connectionFactory);
    this.leaseRepository = Objects.requireNonNull(leaseRepository);
    this.taskExecutionRepository =
            Objects.requireNonNull(taskExecutionRepository);
    this.attemptRepository = Objects.requireNonNull(attemptRepository);
    this.workflowExecutionRepository =
            Objects.requireNonNull(workflowExecutionRepository);
    this.definitionSerializer =
            Objects.requireNonNull(definitionSerializer);
    this.metrics = metrics;
}

    /**
     * Recovers all leases that were expired at the supplied instant.
     *
     * Each lease is recovered in its own transaction. A failure while
     * recovering one lease does not undo already committed recoveries.
     */
    public RecoverySummary recoverExpiredLeases(Instant now)
        throws SQLException {

    Objects.requireNonNull(now, "Recovery time cannot be null");

    List<WorkerLeaseData> candidates =
            leaseRepository.findExpiredActive(now);

    int recovered = 0;
    int retried = 0;
    int failed = 0;
    int skipped = 0;
    int recoveryErrors = 0;

    for (WorkerLeaseData candidate : candidates) {

        try {
            RecoveryOutcome outcome = recoverOne(candidate, now);

            if (metrics != null) {
    switch (outcome) {
        case RETRIED -> {
            metrics.leaseExpired();
            metrics.taskRetried();
        }
        case FAILED -> {
            metrics.leaseExpired();
            metrics.taskFailed();
        }
        case LEASE_ONLY -> metrics.leaseExpired();
        case SKIPPED -> {
            // No lease was recovered, so do not record an expiration.
        }
    }
}


            switch (outcome) {
                case RETRIED -> {
                    recovered++;
                    retried++;
                }
                case FAILED -> {
                    recovered++;
                    failed++;
                }
                case LEASE_ONLY -> recovered++;
                case SKIPPED -> skipped++;
            }

        } catch (SQLException | RuntimeException exception) {

            recoveryErrors++;

            LOGGER.log(
                    Level.SEVERE,
                    "Failed to recover lease: " + candidate.id(),
                    exception
            );
        }
    }

    return new RecoverySummary(
            candidates.size(),
            recovered,
            retried,
            failed,
            skipped,
            recoveryErrors
    );
}
    private RecoveryOutcome recoverOne(
            WorkerLeaseData candidate,
            Instant now
    ) throws SQLException {

        try (Connection connection = connectionFactory.getConnection()) {

            connection.setAutoCommit(false);

            try {
                RecoveryOutcome outcome =
                        recoverInsideTransaction(
                                connection,
                                candidate,
                                now
                        );

                connection.commit();
                return outcome;

            } catch (SQLException | RuntimeException exception) {
                rollbackQuietly(connection);
                throw exception;
            }
        }
    }

    private RecoveryOutcome recoverInsideTransaction(
            Connection connection,
            WorkerLeaseData candidate,
            Instant now
    ) throws SQLException {

        UUID taskExecutionId = candidate.taskExecutionId();

        // Lock order: task first, then lease, then attempt.
        // This follows the task-first locking strategy used by lease
        // acquisition and avoids inconsistent lock ordering.

        TaskExecutionData task = taskExecutionRepository
                .findByIdForUpdate(connection, taskExecutionId)
                .orElseThrow(() -> new SQLException(
                        "Task execution not found: " + taskExecutionId
                ));

        WorkerLeaseData currentLease = leaseRepository
                .findByIdForUpdate(connection, candidate.id())
                .orElse(null);

        // Another recovery process may already have handled this lease.
        if (currentLease == null
                || !"ACTIVE".equals(currentLease.status())
                || now.isBefore(currentLease.expiresAt())) {
            return RecoveryOutcome.SKIPPED;
        }

        if (!currentLease.taskExecutionId().equals(taskExecutionId)) {
            throw new SQLException(
                    "Lease/task execution relationship is inconsistent: "
                            + currentLease.id()
            );
        }

        TaskAttemptData runningAttempt = attemptRepository
                .findRunningByTaskExecutionIdForUpdate(
                        connection,
                        taskExecutionId
                )
                .orElse(null);

        if (!"RUNNING".equals(task.status())) {

            if (runningAttempt != null) {
                throw new SQLException(
                        "Found a RUNNING attempt for non-RUNNING task "
                                + task.taskId()
                );
            }

            // The worker may have acquired a lease but crashed before
            // starting an attempt. Do not manufacture a failed attempt.
            expireLease(connection, currentLease, now);
            return RecoveryOutcome.LEASE_ONLY;
        }

        if (runningAttempt == null) {
            throw new SQLException(
                    "Task is RUNNING but has no RUNNING attempt: "
                            + task.taskId()
            );
        }

        WorkflowExecutionData workflowExecution =
                workflowExecutionRepository
                        .findById(task.workflowExecutionId())
                        .orElseThrow(() -> new SQLException(
                                "Workflow execution not found: "
                                        + task.workflowExecutionId()
                        ));

        WorkflowDefinition definition =
                definitionSerializer.deserialize(
                        workflowExecution.definitionJson()
                );

        TaskDefinition taskDefinition = definition.tasks()
                .stream()
                .filter(item -> item.id().equals(task.taskId()))
                .findFirst()
                .orElseThrow(() -> new SQLException(
                        "Task definition not found in persisted workflow: "
                                + task.taskId()
                ));

        RetryPolicy retryPolicy = taskDefinition.retryPolicy();

        // First persist the abandoned attempt as FAILED.
        TaskAttemptData failedAttempt = createFailedAttempt(
                runningAttempt,
                now
        );

        attemptRepository.update(connection, failedAttempt);

        boolean canRetry =
                retryPolicy.canRetry(runningAttempt.attemptNumber());

        TaskExecutionData updatedTask;

        if (canRetry) {

            long delayMillis = retryPolicy.delayBeforeNextAttempt(
                    runningAttempt.attemptNumber()
            );

            Instant nextRetryAt = now.plusMillis(delayMillis);

            updatedTask = new TaskExecutionData(
                    task.id(),
                    task.workflowExecutionId(),
                    task.taskId(),
                    "READY",
                    null,
                    null,
                    null,
                    task.outputJson(),
                    RECOVERY_ERROR,
                    task.version(),
                    nextRetryAt
            );

        } else {

            Instant startedAt = task.startedAt() != null
                    ? task.startedAt()
                    : runningAttempt.startedAt();

            updatedTask = new TaskExecutionData(
                    task.id(),
                    task.workflowExecutionId(),
                    task.taskId(),
                    "FAILED",
                    startedAt,
                    now,
                    calculateDuration(startedAt, now),
                    task.outputJson(),
                    RECOVERY_ERROR,
                    task.version(),
                    null
            );
        }

        boolean taskUpdated = taskExecutionRepository.update(
                connection,
                updatedTask,
                task.version()
        );

        if (!taskUpdated) {
            throw new SQLException(
                    "Concurrent task update detected: " + task.id()
            );
        }

        // Expire the lease in the same transaction as the attempt
        // and task updates.
        expireLease(connection, currentLease, now);

        return canRetry
                ? RecoveryOutcome.RETRIED
                : RecoveryOutcome.FAILED;
    }

    private TaskAttemptData createFailedAttempt(
            TaskAttemptData attempt,
            Instant now
    ) {

        return new TaskAttemptData(
                attempt.id(),
                attempt.taskExecutionId(),
                attempt.attemptNumber(),
                "FAILED",
                attempt.workerId(),
                attempt.startedAt(),
                now,
                calculateDuration(attempt.startedAt(), now),
                RECOVERY_ERROR
        );
    }

    private void expireLease(
            Connection connection,
            WorkerLeaseData currentLease,
            Instant now
    ) throws SQLException {

        WorkerLease domainLease =
                WorkerLeaseMapper.toDomain(currentLease);

        WorkerLease expiredLease = domainLease.expire(now);

        WorkerLeaseData updatedLease =
                WorkerLeaseMapper.toData(expiredLease);

        boolean updated = leaseRepository.update(
                connection,
                updatedLease,
                currentLease.version()
        );

        if (!updated) {
            throw new SQLException(
                    "Concurrent lease update detected: "
                            + currentLease.id()
            );
        }
    }

    private Long calculateDuration(
            Instant startedAt,
            Instant completedAt
    ) {

        if (startedAt == null) {
            return 0L;
        }

        long duration = Duration.between(
                startedAt,
                completedAt
        ).toMillis();

        return Math.max(0L, duration);
    }

    private void rollbackQuietly(Connection connection) {
        try {
            connection.rollback();
        } catch (SQLException ignored) {
            // Preserve the original failure.
        }
    }

    private enum RecoveryOutcome {
        RETRIED,
        FAILED,
        LEASE_ONLY,
        SKIPPED
    }

    
    public record RecoverySummary(
        int discoveredLeases,
        int recoveredLeases,
        int retriedTasks,
        int failedTasks,
        int skippedLeases,
        int recoveryErrors
) {
}
}
