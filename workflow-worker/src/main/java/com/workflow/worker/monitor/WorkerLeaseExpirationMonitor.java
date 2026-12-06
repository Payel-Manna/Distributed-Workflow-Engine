
package com.workflow.worker.monitor;

import com.workflow.worker.model.WorkerLease;

import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class WorkerLeaseExpirationMonitor implements AutoCloseable {

    private final Supplier<List<WorkerLease>> expiredLeaseSupplier;
    private final Consumer<WorkerLease> expirationHandler;
    private final long checkIntervalMillis;

    private final AtomicBoolean running = new AtomicBoolean(false);

    private ScheduledExecutorService scheduler;

    public WorkerLeaseExpirationMonitor(
            Supplier<List<WorkerLease>> expiredLeaseSupplier,
            Consumer<WorkerLease> expirationHandler,
            long checkIntervalMillis
    ) {
        this.expiredLeaseSupplier =
                Objects.requireNonNull(expiredLeaseSupplier);

        this.expirationHandler =
                Objects.requireNonNull(expirationHandler);

        if (checkIntervalMillis <= 0) {
            throw new IllegalArgumentException(
                    "Check interval must be positive"
            );
        }

        this.checkIntervalMillis = checkIntervalMillis;
    }

    public synchronized void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }

        scheduler = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(
                    task,
                    "worker-lease-expiration-monitor"
            );

            thread.setDaemon(true);
            return thread;
        });

        scheduler.scheduleWithFixedDelay(
                this::checkSafely,
                0,
                checkIntervalMillis,
                TimeUnit.MILLISECONDS
        );
    }

    public void checkNow() {
        List<WorkerLease> expiredLeases =
                expiredLeaseSupplier.get();

        for (WorkerLease lease : expiredLeases) {
            expirationHandler.accept(lease);
        }
    }

    private void checkSafely() {
        try {
            checkNow();
        } catch (Exception exception) {
            System.err.println(
                    "Worker lease expiration check failed: "
                            + exception.getMessage()
            );
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    @Override
    public synchronized void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }

        scheduler.shutdown();

        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException exception) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}

