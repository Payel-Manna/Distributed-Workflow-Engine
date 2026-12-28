package com.workflow.recovery;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically recovers tasks whose lease expired. Safe to run in several
 * processes: each recovery re-checks the lease under a row lock.
 */
public final class WorkerCrashRecoveryMonitor implements AutoCloseable {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(WorkerCrashRecoveryMonitor.class);

    private final WorkerCrashRecoveryService recoveryService;
    private final Duration interval;
    private ScheduledExecutorService scheduler;

    public WorkerCrashRecoveryMonitor(
            WorkerCrashRecoveryService recoveryService,
            Duration interval
    ) {
        this.recoveryService = Objects.requireNonNull(recoveryService);
        this.interval = Objects.requireNonNull(interval);
        if (interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("Interval must be positive");
        }
    }

    public synchronized void start() {
        if (scheduler != null) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "worker-crash-recovery");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleWithFixedDelay(
                this::recoverSafely, 0,
                interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void recoverSafely() {
        try {
            recoveryService.recoverExpiredLeases(Instant.now());
        } catch (Exception exception) {
            LOGGER.error("Crash recovery cycle failed", exception);
        }
    }

    @Override
    public synchronized void close() {
        if (scheduler != null) {
            scheduler.shutdown();
            scheduler = null;
        }
    }
}
