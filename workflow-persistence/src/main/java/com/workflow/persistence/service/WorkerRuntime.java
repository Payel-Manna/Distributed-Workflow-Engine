
package com.workflow.persistence.service;

import com.workflow.worker.model.Worker;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import com.workflow.observability.WorkflowMetrics;

public class WorkerRuntime {

    private final WorkerRegistryService registryService;
    private final WorkerExecutionLoop executionLoop;
    private final String workerName;
    private final String hostname;
    private final Duration heartbeatInterval;
    private final WorkflowMetrics metrics;

    private final Object lifecycleLock = new Object();

    private volatile boolean stopRequested;
    private boolean started;
    private UUID workerId;

    private ScheduledExecutorService heartbeatScheduler;

    private final AtomicReference<SQLException> heartbeatFailure =
            new AtomicReference<>();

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
            null
    );
}
public WorkerRuntime(
        WorkerRegistryService registryService,
        WorkerExecutionLoop executionLoop,
        String workerName,
        String hostname,
        Duration heartbeatInterval,
        WorkflowMetrics metrics
) {
    this.registryService = Objects.requireNonNull(registryService);
    this.executionLoop = Objects.requireNonNull(executionLoop);
    this.workerName = Objects.requireNonNull(workerName);
    this.hostname = Objects.requireNonNull(hostname);
    this.heartbeatInterval = Objects.requireNonNull(heartbeatInterval);
    this.metrics = metrics;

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
            while (!stopRequested) {

                boolean executed = executionLoop.runOnce(
                        worker.id(),
                        leaseDuration
                );

                if (!executed && !stopRequested) {
                    TimeUnit.MILLISECONDS.sleep(
                            idlePollInterval.toMillis()
                    );
                }
            }

        } catch (SQLException | InterruptedException |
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
     * An already-running task is allowed to finish.
     */
    public void stop() {
        stopRequested = true;
    }

    public boolean isRunning() {
        synchronized (lifecycleLock) {
            return started && workerId != null && !stopRequested;
        }
    }

    public UUID getWorkerId() {
        return workerId;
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

        } catch (Exception exception) {

            SQLException failure = exception instanceof SQLException sqlException
                    ? sqlException
                    : new SQLException(
                            "Worker heartbeat failed",
                            exception
                    );

            heartbeatFailure.compareAndSet(null, failure);

            // Stop claiming new tasks.
            // The currently executing task is allowed to finish.
            stopRequested = true;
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

        if (duration.isZero() || duration.isNegative()
                || duration.toMillis() <= 0) {
            throw new IllegalArgumentException(
                    name + " must be at least 1 millisecond"
            );
        }
    }
}
