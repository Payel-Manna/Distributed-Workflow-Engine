
package com.workflow.persistence.service;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public class WorkerExecutionLoop {

    private final WorkerPollingService pollingService;
    private final WorkerTaskExecutor taskExecutor;

    private final Object lifecycleLock = new Object();

    private boolean stopRequested = false;
    private Thread runnerThread;

    public WorkerExecutionLoop(
            WorkerPollingService pollingService,
            WorkerTaskExecutor taskExecutor
    ) {
        this.pollingService = Objects.requireNonNull(
                pollingService,
                "Polling service cannot be null"
        );

        this.taskExecutor = Objects.requireNonNull(
                taskExecutor,
                "Task executor cannot be null"
        );
    }

    /**
     * Executes one global polling cycle.
     */
    public boolean runOnce(
            UUID workerId,
            Duration leaseDuration
    ) throws SQLException {

        validate(workerId, leaseDuration);

        Optional<TaskClaim> claim = pollingService.pollOnce(
                workerId,
                Instant.now(),
                leaseDuration
        );

        return executeClaim(claim);
    }

    /**
     * Executes one polling cycle restricted to a specific workflow.
     * Primarily useful for workflow-scoped execution and integration tests.
     */
    public boolean runOnce(
            UUID workerId,
            Duration leaseDuration,
            UUID workflowExecutionId
    ) throws SQLException {

        validate(workerId, leaseDuration);

        Objects.requireNonNull(
                workflowExecutionId,
                "Workflow execution ID cannot be null"
        );

        Optional<TaskClaim> claim = pollingService.pollOnce(
                workerId,
                Instant.now(),
                leaseDuration,
                workflowExecutionId
        );

        return executeClaim(claim);
    }

    private boolean executeClaim(Optional<TaskClaim> claim)
            throws SQLException {

        if (claim.isEmpty()) {
            return false;
        }

        taskExecutor.execute(claim.get());
        return true;
    }

    /**
     * Continuously polls globally until stop() is requested.
     */
    public void run(
            UUID workerId,
            Duration leaseDuration,
            Duration idlePollInterval
    ) throws SQLException {

        validate(workerId, leaseDuration);
        validate(idlePollInterval, "Idle poll interval");

        synchronized (lifecycleLock) {
            if (runnerThread != null) {
                throw new IllegalStateException(
                        "Worker execution loop is already running"
                );
            }

            stopRequested = false;
            runnerThread = Thread.currentThread();
        }

        try {
            while (true) {

                Optional<TaskClaim> claim = claimNextTaskIfRunning(
                        workerId,
                        leaseDuration
                );

                if (claim.isEmpty()) {
                    if (isStopRequested()) {
                        break;
                    }

                    waitForNextPoll(idlePollInterval);
                    continue;
                }

                taskExecutor.execute(claim.get());
            }

        } finally {
            synchronized (lifecycleLock) {
                runnerThread = null;
                lifecycleLock.notifyAll();
            }
        }
    }

    private Optional<TaskClaim> claimNextTaskIfRunning(
            UUID workerId,
            Duration leaseDuration
    ) throws SQLException {

        synchronized (lifecycleLock) {

            if (stopRequested) {
                return Optional.empty();
            }

            return pollingService.pollOnce(
                    workerId,
                    Instant.now(),
                    leaseDuration
            );
        }
    }

    private void waitForNextPoll(Duration interval) {

        long millis = interval.toMillis();
        int nanos = interval.toNanosPart() % 1_000_000;

        synchronized (lifecycleLock) {

            if (stopRequested) {
                return;
            }

            try {
                lifecycleLock.wait(millis, nanos);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                stopRequested = true;
            }
        }
    }

    private boolean isStopRequested() {
        synchronized (lifecycleLock) {
            return stopRequested;
        }
    }

    public void stop() {
        synchronized (lifecycleLock) {
            stopRequested = true;
            lifecycleLock.notifyAll();
        }
    }

    private static void validate(
            UUID workerId,
            Duration leaseDuration
    ) {
        Objects.requireNonNull(workerId, "Worker ID cannot be null");
        validate(leaseDuration, "Lease duration");
    }

    private static void validate(
            Duration duration,
            String name
    ) {
        Objects.requireNonNull(duration, name + " cannot be null");

        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(
                    name + " must be positive"
            );
        }
    }
}
