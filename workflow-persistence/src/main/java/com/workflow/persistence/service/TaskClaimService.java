
package com.workflow.persistence.service;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.repository.TaskAttemptRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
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

    public TaskClaimService(
            DatabaseConnectionFactory connectionFactory,
            TaskExecutionRepository taskExecutionRepository,
            TaskAttemptRepository taskAttemptRepository,
            WorkerLeaseService workerLeaseService
    ) {
        this.connectionFactory =
                Objects.requireNonNull(connectionFactory);

        this.taskExecutionRepository =
                Objects.requireNonNull(taskExecutionRepository);

        this.taskAttemptRepository =
                Objects.requireNonNull(taskAttemptRepository);

        this.workerLeaseService =
                Objects.requireNonNull(workerLeaseService);
    }

    /**
     * Claims the next eligible READY task for a worker.
     *
     * Task transition, lease acquisition, and attempt creation
     * happen inside one database transaction.
     *
     * Returns Optional.empty() when no eligible task exists.
     */
    public Optional<TaskClaim> claimNextReadyTask(
            UUID workerId,
            Instant now,
            Duration leaseDuration
    ) throws SQLException {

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

        try (Connection connection = connectionFactory.getConnection()) {

            connection.setAutoCommit(false);

            try {
                // Step 1: Find and lock an eligible READY task.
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

                TaskExecutionData task = candidate.get();

                // Step 2: Transition READY -> RUNNING.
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
                            "Task was concurrently modified: "
                                    + task.id()
                    );
                }

                // Step 3: Acquire the lease on the SAME connection.
                WorkerLease lease = workerLeaseService.acquire(
                        connection,
                        task.id(),
                        workerId,
                        now,
                        leaseDuration
                );

                // Step 4: Determine the next attempt number.
                int latestAttemptNumber =
                        taskAttemptRepository.findLatestAttemptNumber(
                                connection,
                                task.id()
                        );

                int nextAttemptNumber = latestAttemptNumber + 1;

                // Step 5: Create a RUNNING attempt.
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

                // Step 6: Commit all three changes together.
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
