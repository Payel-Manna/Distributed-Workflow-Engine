
package com.workflow.persistence.service;

import com.workflow.observability.WorkflowMetrics;
import com.workflow.worker.model.Worker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class WorkerRuntime {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(WorkerRuntime.class);

    private final WorkerRegistryService registryService;
    private final WorkerExecutionLoop executionLoop;
    private final String workerName;
    private final String hostname;
    private final Duration heartbeatInterval;
    private final WorkflowMetrics metrics;
    private final int maxConcurrency;

    private final Object lifecycleLock = new Object();

    private volatile boolean stopRequested;
    private boolean started;
    private UUID workerId;

    private ScheduledExecutorService heartbeatScheduler;

    private final AtomicReference<SQLException> heartbeatFailure =
            new AtomicReference<>();

    /**
     * Backward-compatible constructor.
     * Defaults to one concurrent task.
     */
    public WorkerRuntime(
            WorkerRegistryService registryService,
            WorkerExecutionLoop executionLoop,
            String workerName,
            String hostname,
            Duration heartbeatInterval
    ) {
        this(
                registryService,
                executionLoop,
                workerName,
                hostname,
                heartbeatInterval,
                null,
                1
        );
    }

    /**
     * Backward-compatible constructor with metrics.
     * Defaults to one concurrent task.
     */
    public WorkerRuntime(
            WorkerRegistryService registryService,
            WorkerExecutionLoop executionLoop,
            String workerName,
            String hostname,
            Duration heartbeatInterval,
            WorkflowMetrics metrics
    ) {
        this(
                registryService,
                executionLoop,
                workerName,
                hostname,
                heartbeatInterval,
                metrics,
                1
        );
    }

    /**
     * Constructor supporting configurable task concurrency.
     */
    public WorkerRuntime(
            WorkerRegistryService registryService,
            WorkerExecutionLoop executionLoop,
            String workerName,
            String hostname,
            Duration heartbeatInterval,
            WorkflowMetrics metrics,
            int maxConcurrency
    ) {
        this.registryService = Objects.requireNonNull(registryService);
        this.executionLoop = Objects.requireNonNull(executionLoop);
        this.workerName = Objects.requireNonNull(workerName);
        this.hostname = Objects.requireNonNull(hostname);
        this.heartbeatInterval = Objects.requireNonNull(heartbeatInterval);
        this.metrics = metrics;

        if (maxConcurrency <= 0) {
            throw new IllegalArgumentException(
                    "Maximum concurrency must be positive"
            );
        }

        this.maxConcurrency = maxConcurrency;

        validatePositive(heartbeatInterval, "Heartbeat interval");
    }

    /**
     * Starts the worker runtime.
     *
     * This method blocks until shutdown or failure.
     */
    public void run(
            Duration leaseDuration,
            Duration idlePollInterval
    ) throws SQLException, InterruptedException {

        validatePositive(leaseDuration, "Lease duration");
        validatePositive(idlePollInterval, "Idle poll interval");

        if (metrics != null) {
    metrics.setWorkerCapacity(maxConcurrency);
}

        synchronized (lifecycleLock) {
            if (started) {
                throw new IllegalStateException(
                        "Worker runtime can only be started once"
                );
            }

            if (stopRequested) {
                throw new IllegalStateException(
                        "Worker runtime has already been stopped"
                );
            }

            started = true;
        }

        Worker worker = registryService.register(
                workerName,
                hostname
        );

        workerId = worker.id();

        if (metrics != null) {
            metrics.workerRegistered();
        }

        startHeartbeatScheduler();

        Throwable executionFailure = null;

        try {
            executionLoop.run(
                    worker.id(),
                    leaseDuration,
                    idlePollInterval,
                    maxConcurrency
            );

        } catch (SQLException | 
                 RuntimeException | Error exception) {

            executionFailure = exception;
            throw exception;

        } finally {

            shutdownHeartbeatScheduler();

            try {
                registryService.stop(worker.id());

                if (metrics != null) {
                    metrics.workerStopped();
                }

            } catch (SQLException cleanupException) {

                if (executionFailure != null) {
                    executionFailure.addSuppressed(cleanupException);
                } else {
                    throw cleanupException;
                }

            } finally {
                synchronized (lifecycleLock) {
                    workerId = null;
                }
            }
        }

        SQLException failure = heartbeatFailure.get();

        if (failure != null) {
            throw new SQLException(
                    "Worker runtime stopped because heartbeat failed",
                    failure
            );
        }
    }

    /**
     * Requests graceful shutdown.
     *
     * New tasks will no longer be claimed.
     * Already-running tasks are allowed to finish.
     */
    public void stop() {
        stopRequested = true;
        executionLoop.stop();
    }

    public boolean isRunning() {
        synchronized (lifecycleLock) {
            return started && workerId != null && !stopRequested;
        }
    }

    public UUID getWorkerId() {
        return workerId;
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    private void startHeartbeatScheduler() {

        heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(
                runnable -> {
                    Thread thread = new Thread(
                            runnable,
                            "worker-heartbeat-" + workerName
                    );

                    thread.setDaemon(true);
                    return thread;
                }
        );

        heartbeatScheduler.scheduleWithFixedDelay(
                this::sendHeartbeatSafely,
                heartbeatInterval.toMillis(),
                heartbeatInterval.toMillis(),
                TimeUnit.MILLISECONDS
        );
    }

    private void sendHeartbeatSafely() {

        UUID currentWorkerId = workerId;

        if (currentWorkerId == null || stopRequested) {
            return;
        }

        try {
    registryService.heartbeat(
            currentWorkerId,
            Instant.now()
    );

    if (metrics != null) {
        metrics.heartbeatSucceeded();
    }

} catch (SQLException | WorkerConcurrencyException exception) {

    // Transient: keep running and try again at the next interval.
    if (metrics != null) {
        metrics.heartbeatFailed();
    }
    LOGGER.warn("Heartbeat failed, will retry", exception);

} catch (Exception exception) {

    SQLException failure =
            exception instanceof SQLException sqlException
                    ? sqlException
                    : new SQLException(
                            "Worker heartbeat failed",
                            exception
                    );

    if (heartbeatFailure.compareAndSet(null, failure)) {
        if (metrics != null) {
            metrics.heartbeatFailed();
        }
    }

    // Stop claiming new tasks.
    // Allow currently executing tasks to finish.
    stopRequested = true;
    executionLoop.stop();
}
    }

    private void shutdownHeartbeatScheduler() {

        ScheduledExecutorService scheduler = heartbeatScheduler;

        if (scheduler == null) {
            return;
        }

        scheduler.shutdownNow();

        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }

        } catch (InterruptedException exception) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static void validatePositive(
            Duration duration,
            String name
    ) {
        Objects.requireNonNull(duration, name + " cannot be null");

        if (duration.isZero()
                || duration.isNegative()
                || duration.toMillis() <= 0) {

            throw new IllegalArgumentException(
                    name + " must be at least 1 millisecond"
            );
        }
    }
}
