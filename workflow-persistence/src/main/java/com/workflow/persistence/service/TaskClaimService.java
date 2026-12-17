
package com.workflow.persistence.service;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskAttemptRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;
import com.workflow.worker.model.WorkerLease;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public class TaskClaimService {

    private final DatabaseConnectionFactory connectionFactory;
    private final TaskExecutionRepository taskExecutionRepository;
    private final TaskAttemptRepository taskAttemptRepository;
    private final WorkerLeaseService workerLeaseService;
    private final WorkflowExecutionRepository workflowExecutionRepository;

    // Backward-compatible constructor.
    public TaskClaimService(
            DatabaseConnectionFactory connectionFactory,
            TaskExecutionRepository taskExecutionRepository,
            TaskAttemptRepository taskAttemptRepository,
            WorkerLeaseService workerLeaseService
    ) {
        this(
                connectionFactory,
                taskExecutionRepository,
                taskAttemptRepository,
                workerLeaseService,
                null
        );
    }

    // Production constructor.
    public TaskClaimService(
            DatabaseConnectionFactory connectionFactory,
            TaskExecutionRepository taskExecutionRepository,
            TaskAttemptRepository taskAttemptRepository,
            WorkerLeaseService workerLeaseService,
            WorkflowExecutionRepository workflowExecutionRepository
    ) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
        this.taskExecutionRepository =
                Objects.requireNonNull(taskExecutionRepository);
        this.taskAttemptRepository =
                Objects.requireNonNull(taskAttemptRepository);
        this.workerLeaseService =
                Objects.requireNonNull(workerLeaseService);
        this.workflowExecutionRepository = workflowExecutionRepository;
    }

    /**
     * Claims the next READY task from any eligible workflow.
     * This is the normal production worker polling path.
     */
    public Optional<TaskClaim> claimNextReadyTask(
            UUID workerId,
            Instant now,
            Duration leaseDuration
    ) throws SQLException {

        return claimNextReadyTaskInternal(
                workerId,
                now,
                leaseDuration,
                null
        );
    }

    /**
     * Claims the next READY task belonging only to the specified workflow.
     */
    public Optional<TaskClaim> claimNextReadyTask(
            UUID workerId,
            Instant now,
            Duration leaseDuration,
            UUID workflowExecutionId
    ) throws SQLException {

        Objects.requireNonNull(
                workflowExecutionId,
                "Workflow execution ID cannot be null"
        );

        if (workflowExecutionRepository == null) {
            throw new IllegalStateException(
                    "Workflow-scoped claiming requires "
                            + "WorkflowExecutionRepository"
            );
        }

        return claimNextReadyTaskInternal(
                workerId,
                now,
                leaseDuration,
                workflowExecutionId
        );
    }

    private Optional<TaskClaim> claimNextReadyTaskInternal(
            UUID workerId,
            Instant now,
            Duration leaseDuration,
            UUID scopedWorkflowExecutionId
    ) throws SQLException {

        validate(workerId, now, leaseDuration);

        try (Connection connection = connectionFactory.getConnection()) {

            connection.setAutoCommit(false);

            try {

                TaskExecutionData task;

                if (scopedWorkflowExecutionId != null) {

                    /*
                     * WORKFLOW-SCOPED CLAIM
                     *
                     * STEP 1:
                     * Lock the requested workflow first.
                     *
                     * This preserves the workflow -> task -> lease
                     * lock ordering used by the production engine.
                     */
                    WorkflowExecutionData workflow =
                            workflowExecutionRepository.findByIdForUpdate(
                                    connection,
                                    scopedWorkflowExecutionId
                            ).orElse(null);

                    if (workflow == null) {
                        connection.commit();
                        return Optional.empty();
                    }

                    if (!isClaimableWorkflowStatus(workflow.status())) {
                        connection.commit();
                        return Optional.empty();
                    }

                    /*
                     * STEP 2:
                     * Find a READY task only inside this workflow.
                     */
                    Optional<TaskExecutionData> lockedTask =
                            taskExecutionRepository
                                    .findNextEligibleReadyTaskForUpdate(
                                            connection,
                                            now,
                                            scopedWorkflowExecutionId
                                    );

                    if (lockedTask.isEmpty()) {
                        connection.commit();
                        return Optional.empty();
                    }

                    task = lockedTask.get();

                } else if (workflowExecutionRepository != null) {

                    /*
                     * GLOBAL PRODUCTION CLAIM
                     *
                     * STEP 1:
                     * Discover a candidate without locking its task row.
                     */
                    Optional<TaskExecutionData> candidate =
                            taskExecutionRepository.findNextEligibleReadyTask(
                                    connection,
                                    now
                            );

                    if (candidate.isEmpty()) {
                        connection.commit();
                        return Optional.empty();
                    }

                    UUID workflowExecutionId =
                            candidate.get().workflowExecutionId();

                    /*
                     * STEP 2:
                     * Lock the workflow before locking the task.
                     */
                    WorkflowExecutionData workflow =
                            workflowExecutionRepository.findByIdForUpdate(
                                    connection,
                                    workflowExecutionId
                            ).orElse(null);

                    if (workflow == null
                            || !isClaimableWorkflowStatus(workflow.status())) {

                        connection.commit();
                        return Optional.empty();
                    }

                    /*
                     * STEP 3:
                     * Re-query inside the locked workflow.
                     */
                    Optional<TaskExecutionData> lockedTask =
                            taskExecutionRepository
                                    .findNextEligibleReadyTaskForUpdate(
                                            connection,
                                            now,
                                            workflowExecutionId
                                    );

                    if (lockedTask.isEmpty()) {
                        connection.commit();
                        return Optional.empty();
                    }

                    task = lockedTask.get();

                } else {

                    /*
                     * Legacy compatibility path.
                     *
                     * This path does not provide workflow-level
                     * serialization and should not be used by production
                     * concurrent workers.
                     */
                    Optional<TaskExecutionData> candidate =
                            taskExecutionRepository
                                    .findNextEligibleReadyTaskForUpdate(
                                            connection,
                                            now
                                    );

                    if (candidate.isEmpty()) {
                        connection.commit();
                        return Optional.empty();
                    }

                    task = candidate.get();
                }

                /*
                 * STEP 4:
                 * Transition READY -> RUNNING.
                 */
                TaskExecutionData claimedTask =
                        new TaskExecutionData(
                                task.id(),
                                task.workflowExecutionId(),
                                task.taskId(),
                                "RUNNING",
                                now,
                                null,
                                null,
                                task.outputJson(),
                                null,
                                task.version() + 1,
                                null
                        );

                boolean taskUpdated =
                        taskExecutionRepository.update(
                                connection,
                                claimedTask,
                                task.version()
                        );

                if (!taskUpdated) {
                    throw new SQLException(
                            "Task was concurrently modified: " + task.id()
                    );
                }

                /*
                 * STEP 5:
                 * Acquire the worker lease in this transaction.
                 */
                WorkerLease lease = workerLeaseService.acquire(
                        connection,
                        task.id(),
                        workerId,
                        now,
                        leaseDuration
                );

                /*
                 * STEP 6:
                 * Determine the next attempt number.
                 */
                int latestAttemptNumber =
                        taskAttemptRepository.findLatestAttemptNumber(
                                connection,
                                task.id()
                        );

                int nextAttemptNumber = latestAttemptNumber + 1;

                /*
                 * STEP 7:
                 * Insert the RUNNING attempt.
                 */
                TaskAttemptData attempt = new TaskAttemptData(
                        UUID.randomUUID(),
                        task.id(),
                        nextAttemptNumber,
                        "RUNNING",
                        workerId.toString(),
                        now,
                        null,
                        null,
                        null
                );

                taskAttemptRepository.save(connection, attempt);

                /*
                 * STEP 8:
                 * Update workflow status and maximum concurrency.
                 */
                if (workflowExecutionRepository != null) {
                    updateWorkflowConcurrency(
                            connection,
                            task.workflowExecutionId(),
                            now
                    );
                }

                /*
                 * STEP 9:
                 * Commit task, lease, attempt, and workflow changes together.
                 */
                connection.commit();

                return Optional.of(
                        new TaskClaim(
                                claimedTask,
                                lease,
                                attempt
                        )
                );

            } catch (SQLException | RuntimeException exception) {

                rollbackQuietly(connection, exception);
                throw exception;
            }
        }
    }

    private void updateWorkflowConcurrency(
            Connection connection,
            UUID workflowExecutionId,
            Instant now
    ) throws SQLException {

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

        if (!isClaimableWorkflowStatus(workflow.status())) {
            throw new SQLException(
                    "Cannot claim a task for workflow in status: "
                            + workflow.status()
            );
        }

        /*
         * This count includes the task claimed earlier in this transaction.
         */
        int currentlyRunning =
                taskExecutionRepository.countRunningByWorkflowExecutionId(
                        connection,
                        workflowExecutionId
                );

        int updatedMaximum = Math.max(
                workflow.maxObservedConcurrency(),
                currentlyRunning
        );

        boolean needsUpdate =
                !"RUNNING".equals(workflow.status())
                        || updatedMaximum > workflow.maxObservedConcurrency();

        if (!needsUpdate) {
            return;
        }

        WorkflowExecutionData updatedWorkflow =
                new WorkflowExecutionData(
                        workflow.id(),
                        workflow.workflowId(),
                        "RUNNING",
                        workflow.definitionJson(),
                        workflow.createdAt(),
                        workflow.startedAt() == null
                                ? now
                                : workflow.startedAt(),
                        null,
                        updatedMaximum,
                        workflow.version() + 1,
                        workflow.idempotencyKey(),
                        workflow.requestHash()
                );

        boolean updated = workflowExecutionRepository.update(
                connection,
                updatedWorkflow,
                workflow.version()
        );

        if (!updated) {
            throw new SQLException(
                    "Failed to update workflow concurrency: "
                            + workflowExecutionId
            );
        }
    }

    private static boolean isClaimableWorkflowStatus(String status) {
        return "CREATED".equals(status)
                || "RUNNING".equals(status);
    }

    private static void validate(
            UUID workerId,
            Instant now,
            Duration leaseDuration
    ) {

        Objects.requireNonNull(workerId, "Worker ID cannot be null");
        Objects.requireNonNull(now, "Current time cannot be null");
        Objects.requireNonNull(
                leaseDuration,
                "Lease duration cannot be null"
        );

        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException(
                    "Lease duration must be positive"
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
}
