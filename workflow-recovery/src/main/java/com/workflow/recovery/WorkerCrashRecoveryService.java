
package com.workflow.recovery;

import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.observability.WorkflowMetrics;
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

    private static final String CANCELLATION_MESSAGE =
            "Workflow cancellation requested; worker lease expired";

    private static final Logger LOGGER =
            Logger.getLogger(WorkerCrashRecoveryService.class.getName());

    private final DatabaseConnectionFactory connectionFactory;
    private final WorkerLeaseRepository leaseRepository;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskAttemptRepository attemptRepository;
    private final WorkflowExecutionRepository workflowExecutionRepository;
    private final WorkflowDefinitionSerializer definitionSerializer;
    private final WorkflowMetrics metrics;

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
                        case CANCELLED, LEASE_ONLY -> metrics.leaseExpired();
                        case SKIPPED -> {
                            // No lease was recovered.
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
                    case CANCELLED, LEASE_ONLY -> recovered++;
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
                rollbackQuietly(connection, exception);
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

        /*
         * Obtain the workflow ID without acquiring a row lock.
         *
         * We need this ID to establish the global lock order:
         *
         * workflow -> task -> lease -> attempt
         *
         * The task is re-read under lock immediately afterward.
         */
        TaskExecutionData taskSnapshot =
                taskExecutionRepository.findById(taskExecutionId)
                        .orElseThrow(() ->
                                new SQLException(
                                        "Task execution not found: "
                                                + taskExecutionId
                                )
                        );

        UUID workflowExecutionId =
                taskSnapshot.workflowExecutionId();

        // Step 1: Lock workflow FIRST.
        WorkflowExecutionData workflow =
                workflowExecutionRepository.findByIdForUpdate(
                        connection,
                        workflowExecutionId
                ).orElseThrow(() ->
                        new SQLException(
                                "Workflow execution not found: "
                                        + workflowExecutionId
                        )
                );

        // Step 2: Lock task SECOND.
        TaskExecutionData task =
                taskExecutionRepository.findByIdForUpdate(
                        connection,
                        taskExecutionId
                ).orElseThrow(() ->
                        new SQLException(
                                "Task execution not found: "
                                        + taskExecutionId
                        )
                );

        if (!task.workflowExecutionId().equals(workflow.id())) {
            throw new SQLException(
                    "Task/workflow relationship is inconsistent: "
                            + task.id()
            );
        }

        // Step 3: Lock lease THIRD.
        WorkerLeaseData currentLease =
                leaseRepository.findByIdForUpdate(
                        connection,
                        candidate.id()
                ).orElse(null);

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

        // Step 4: Lock the running attempt.
        TaskAttemptData runningAttempt =
                attemptRepository.findRunningByTaskExecutionIdForUpdate(
                        connection,
                        taskExecutionId
                ).orElse(null);

        /*
         * Handle a lease whose task is no longer RUNNING.
         *
         * This can happen if a worker acquired a lease but crashed before
         * starting an attempt, or if the task was already transitioned.
         */
        if (!"RUNNING".equals(task.status())) {

            if (runningAttempt != null) {
                throw new SQLException(
                        "Found a RUNNING attempt for non-RUNNING task "
                                + task.taskId()
                );
            }

            expireLease(connection, currentLease, now);

            if ("CANCELLING".equals(workflow.status())) {
                finalizeCancellationIfComplete(
                        connection,
                        workflow,
                        workflowExecutionId,
                        now
                );
            }

            return RecoveryOutcome.LEASE_ONLY;
        }

        if (runningAttempt == null) {
            throw new SQLException(
                    "Task is RUNNING but has no RUNNING attempt: "
                            + task.taskId()
            );
        }

        /*
         * Cancellation takes precedence over retry policy.
         *
         * An abandoned task in a CANCELLING workflow must never be
         * returned to READY or marked FAILED.
         */
        if ("CANCELLING".equals(workflow.status())
                || "CANCELLED".equals(workflow.status())) {

            return recoverCancelledTask(
                    connection,
                    workflow,
                    task,
                    runningAttempt,
                    currentLease,
                    now
            );
        }

        /*
         * Ordinary worker-crash recovery.
         *
         * Preserve the original retry and failure behavior.
         */
        WorkflowDefinition definition =
                definitionSerializer.deserialize(
                        workflow.definitionJson()
                );

        TaskDefinition taskDefinition = definition.tasks()
                .stream()
                .filter(item -> item.id().equals(task.taskId()))
                .findFirst()
                .orElseThrow(() ->
                        new SQLException(
                                "Task definition not found in persisted workflow: "
                                        + task.taskId()
                        )
                );

        RetryPolicy retryPolicy = taskDefinition.retryPolicy();

        // First persist the abandoned attempt as FAILED.
        TaskAttemptData failedAttempt = createFailedAttempt(
                runningAttempt,
                now
        );

        attemptRepository.update(connection, failedAttempt);

        boolean canRetry = retryPolicy.canRetry(
                runningAttempt.attemptNumber()
        );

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
                    task.version() + 1,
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
                    task.version() + 1,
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

        // Expire the lease in the same transaction.
        expireLease(connection, currentLease, now);

        return canRetry
                ? RecoveryOutcome.RETRIED
                : RecoveryOutcome.FAILED;
    }

    /**
     * Recovers a worker crash while its workflow is being cancelled.
     *
     * The attempt and task are both marked CANCELLED. No retry is scheduled.
     * The lease is expired in the same transaction.
     */
    private RecoveryOutcome recoverCancelledTask(
            Connection connection,
            WorkflowExecutionData workflow,
            TaskExecutionData task,
            TaskAttemptData runningAttempt,
            WorkerLeaseData currentLease,
            Instant now
    ) throws SQLException {

        TaskAttemptData cancelledAttempt = new TaskAttemptData(
                runningAttempt.id(),
                runningAttempt.taskExecutionId(),
                runningAttempt.attemptNumber(),
                "CANCELLED",
                runningAttempt.workerId(),
                runningAttempt.startedAt(),
                now,
                calculateDuration(runningAttempt.startedAt(), now),
                CANCELLATION_MESSAGE
        );

        attemptRepository.update(
                connection,
                cancelledAttempt
        );

        Instant startedAt = task.startedAt() != null
                ? task.startedAt()
                : runningAttempt.startedAt();

        TaskExecutionData cancelledTask = new TaskExecutionData(
                task.id(),
                task.workflowExecutionId(),
                task.taskId(),
                "CANCELLED",
                startedAt,
                now,
                calculateDuration(startedAt, now),
                task.outputJson(),
                CANCELLATION_MESSAGE,
                task.version() + 1,
                null
        );

        boolean taskUpdated = taskExecutionRepository.update(
                connection,
                cancelledTask,
                task.version()
        );

        if (!taskUpdated) {
            throw new SQLException(
                    "Could not cancel recovered task: " + task.id()
            );
        }

        expireLease(connection, currentLease, now);

        /*
         * The workflow row is already locked.
         * Finalize it only when no other tasks remain RUNNING.
         */
        finalizeCancellationIfComplete(
                connection,
                workflow,
                workflow.id(),
                now
        );

        return RecoveryOutcome.CANCELLED;
    }

    /**
     * Transitions CANCELLING -> CANCELLED when no RUNNING tasks remain.
     *
     * This method must be called while holding the workflow row lock.
     */
    private void finalizeCancellationIfComplete(
            Connection connection,
            WorkflowExecutionData workflow,
            UUID workflowExecutionId,
            Instant now
    ) throws SQLException {

        if (!"CANCELLING".equals(workflow.status())) {
            return;
        }

        int runningTasks =
                taskExecutionRepository.countRunningByWorkflowExecutionId(
                        connection,
                        workflowExecutionId
                );

        if (runningTasks > 0) {
            return;
        }

        WorkflowExecutionData cancelledWorkflow =
                new WorkflowExecutionData(
                        workflow.id(),
                        workflow.workflowId(),
                        "CANCELLED",
                        workflow.definitionJson(),
                        workflow.createdAt(),
                        workflow.startedAt(),
                        now,
                        workflow.maxObservedConcurrency(),
                        workflow.version() + 1,
                        workflow.idempotencyKey(),
                        workflow.requestHash()
                );

        boolean updated = workflowExecutionRepository.update(
                connection,
                cancelledWorkflow,
                workflow.version()
        );

        if (!updated) {
            throw new SQLException(
                    "Could not finalize workflow cancellation: "
                            + workflowExecutionId
            );
        }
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

    private void rollbackQuietly(
        Connection connection,
        Throwable originalException
) {
    try {
        connection.rollback();
    } catch (SQLException rollbackException) {
        originalException.addSuppressed(rollbackException);
    }
}

    private enum RecoveryOutcome {
        RETRIED,
        FAILED,
        CANCELLED,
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
