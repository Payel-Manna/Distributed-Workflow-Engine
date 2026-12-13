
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
     * Executes one polling cycle.
     *
     * @return true if a task was claimed and executed.
     */
    public boolean runOnce(
            UUID workerId,
            Duration leaseDuration
    ) throws SQLException {

        Objects.requireNonNull(workerId);
        validatePositive(leaseDuration, "Lease duration");

        Optional<TaskClaim> claim = pollingService.pollOnce(
                workerId,
                Instant.now(),
                leaseDuration
        );

        if (claim.isEmpty()) {
            return false;
        }

        taskExecutor.execute(claim.get(), Instant.now());

        return true;
    }

    /**
     * Continuously polls for work until stop() is requested.
     *
     * Only one thread may run this loop at a time.
     */
    public void run(
            UUID workerId,
            Duration leaseDuration,
            Duration idlePollInterval
    ) throws SQLException {

        Objects.requireNonNull(workerId);
        validatePositive(leaseDuration, "Lease duration");
        validatePositive(idlePollInterval, "Idle poll interval");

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

                // Finish the already-claimed task even if stop()
                // is requested while the handler is executing.
                taskExecutor.execute(
                        claim.get(),
                        Instant.now()
                );
            }

        } finally {
            synchronized (lifecycleLock) {
                runnerThread = null;
                lifecycleLock.notifyAll();
            }
        }
    }

    /**
     * Atomically checks the shutdown flag and claims a task.
     *
     * stop() cannot complete its state change in the middle
     * of this claim operation.
     */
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

    /**
     * Requests graceful shutdown.
     *
     * An idle worker wakes immediately.
     * An executing task is allowed to finish.
     */
    public void stop() {

        synchronized (lifecycleLock) {
            stopRequested = true;
            lifecycleLock.notifyAll();
        }
    }

    private static void validatePositive(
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
