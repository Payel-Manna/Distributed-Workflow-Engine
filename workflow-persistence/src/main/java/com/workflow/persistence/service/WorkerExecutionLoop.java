package com.workflow.persistence.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class WorkerExecutionLoop {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(WorkerExecutionLoop.class);

    private static final Duration INITIAL_ERROR_BACKOFF = Duration.ofMillis(500);
    private static final Duration MAX_ERROR_BACKOFF = Duration.ofSeconds(30);

    private final WorkerPollingService pollingService;
    private final WorkerTaskExecutor taskExecutor;

    private final Object lifecycleLock = new Object();

    private boolean stopRequested;
    private boolean wakeRequested;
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

    public boolean runOnce(
            UUID workerId,
            Duration leaseDuration
    ) throws SQLException {

        validate(workerId, leaseDuration);

        return executeClaim(
                pollingService.pollOnce(workerId, Instant.now(), leaseDuration)
        );
    }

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

        return executeClaim(
                pollingService.pollOnce(
                        workerId,
                        Instant.now(),
                        leaseDuration,
                        workflowExecutionId
                )
        );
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
     * Backwards-compatible sequential execution.
     */
    public void run(
            UUID workerId,
            Duration leaseDuration,
            Duration idlePollInterval
    ) throws SQLException {

        run(workerId, leaseDuration, idlePollInterval, 1);
    }

    /**
     * Runs a bounded number of tasks concurrently.
     *
     * The coordinator reserves a slot before claiming a task.
     * Therefore, no claimed task waits in an execution queue.
     */
    public void run(
            UUID workerId,
            Duration leaseDuration,
            Duration idlePollInterval,
            int maxConcurrency
    ) throws SQLException {

        validate(workerId, leaseDuration);
        validate(idlePollInterval, "Idle poll interval");

        if (maxConcurrency <= 0) {
            throw new IllegalArgumentException(
                    "Maximum concurrency must be positive"
            );
        }

        synchronized (lifecycleLock) {
            if (runnerThread != null) {
                throw new IllegalStateException(
                        "Worker execution loop is already running"
                );
            }

            stopRequested = false;
            runnerThread = Thread.currentThread();
        }

        Semaphore availableSlots = new Semaphore(maxConcurrency);

        ExecutorService taskPool = Executors.newFixedThreadPool(
                maxConcurrency,
                runnable -> {
                    Thread thread = new Thread(
                            runnable,
                            "workflow-task-" + workerId
                    );
                    thread.setDaemon(false);
                    return thread;
                }
        );

        AtomicReference<Error> fatalError = new AtomicReference<>();
        Duration backoff = INITIAL_ERROR_BACKOFF;

        try {
            while (fatalError.get() == null) {

                if (isStopRequested()) {
                    if (availableSlots.availablePermits() == maxConcurrency) {
                        break;
                    }

                    waitForActiveTasks();
                    continue;
                }

                // Reserve capacity BEFORE claiming a task.
                if (!availableSlots.tryAcquire()) {
                    waitForNextPoll(Duration.ofMillis(10));
                    continue;
                }

                Optional<TaskClaim> claim;

                try {
                    claim = claimNextTaskIfRunning(
                            workerId,
                            leaseDuration
                    );
                    backoff = INITIAL_ERROR_BACKOFF;
                } catch (SQLException | RuntimeException exception) {
                    // Usually a database outage: back off and try again.
                    availableSlots.release();
                    LOGGER.warn("Polling failed, retrying in {} ms",
                            backoff.toMillis(), exception);
                    waitForNextPoll(backoff);
                    backoff = nextBackoff(backoff);
                    continue;
                }

                if (claim.isEmpty()) {
                    availableSlots.release();

                    if (!isStopRequested()) {
                        waitForWorkOrNextPoll(idlePollInterval);
                    }

                    continue;
                }

                TaskClaim taskClaim = claim.get();

                try {
                    taskPool.execute(() -> {
                        try {
                            taskExecutor.execute(taskClaim);
                        } catch (SQLException | RuntimeException exception) {
                            // Lease renewal has stopped, so crash recovery
                            // picks the task up once the lease expires.
                            LOGGER.error("Task execution could not be completed",
                                    exception);
                        } catch (Error error) {
                            fatalError.compareAndSet(null, error);
                            stop();
                        } finally {
                            availableSlots.release();

                            synchronized (lifecycleLock) {
                                lifecycleLock.notifyAll();
                            }
                        }
                    });
                } catch (RuntimeException exception) {
                    availableSlots.release();
                    throw exception;
                }
            }

        } finally {
            taskPool.shutdown();

            try {
                while (!taskPool.awaitTermination(1, TimeUnit.SECONDS)) {
                    // Allow all already-claimed tasks to finish.
                }
            } catch (InterruptedException exception) {
                taskPool.shutdownNow();
                Thread.currentThread().interrupt();

                throw new SQLException(
                        "Interrupted while waiting for running tasks to finish",
                        exception
                );
            }

            synchronized (lifecycleLock) {
                runnerThread = null;
                lifecycleLock.notifyAll();
            }
        }

        Error error = fatalError.get();

        if (error != null) {
            throw error;
        }
    }

    private static Duration nextBackoff(Duration current) {
        Duration doubled = current.multipliedBy(2);
        return doubled.compareTo(MAX_ERROR_BACKOFF) > 0
                ? MAX_ERROR_BACKOFF
                : doubled;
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

        synchronized (lifecycleLock) {
            if (stopRequested) {
                return;
            }

            try {
                long millis = interval.toMillis();
                int nanos = interval.toNanosPart() % 1_000_000;

                lifecycleLock.wait(millis, nanos);

            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                stopRequested = true;
            }
        }
    }

    /**
     * Ends an idle wait early because new work may exist. The flag keeps a
     * signal that arrives between an empty claim and the wait from being lost.
     */
    public void wakeUp() {
        synchronized (lifecycleLock) {
            wakeRequested = true;
            lifecycleLock.notifyAll();
        }
    }

    private void waitForWorkOrNextPoll(Duration interval) {
        synchronized (lifecycleLock) {
            if (!wakeRequested) {
                waitForNextPoll(interval);
            }
            wakeRequested = false;
        }
    }

    private void waitForActiveTasks() {
    synchronized (lifecycleLock) {
        try {
            lifecycleLock.wait(10);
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