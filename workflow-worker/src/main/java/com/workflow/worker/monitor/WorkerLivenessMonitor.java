
package com.workflow.worker.monitor;

import com.workflow.worker.model.Worker;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class WorkerLivenessMonitor implements AutoCloseable {

    private final Supplier<List<Worker>> unhealthyWorkerSupplier;
    private final Consumer<Worker> unhealthyWorkerHandler;
    private final long checkIntervalMillis;

    private ScheduledExecutorService scheduler;

    public WorkerLivenessMonitor(
            Supplier<List<Worker>> unhealthyWorkerSupplier,
            Consumer<Worker> unhealthyWorkerHandler,
            long checkIntervalMillis
    ) {
        this.unhealthyWorkerSupplier = Objects.requireNonNull(
                unhealthyWorkerSupplier
        );

        this.unhealthyWorkerHandler = Objects.requireNonNull(
                unhealthyWorkerHandler
        );

        if (checkIntervalMillis <= 0) {
            throw new IllegalArgumentException(
                    "Check interval must be positive"
            );
        }

        this.checkIntervalMillis = checkIntervalMillis;
    }

    public synchronized void start() {
        if (scheduler != null && !scheduler.isShutdown()) {
            throw new IllegalStateException(
                    "Liveness monitor is already running"
            );
        }

        scheduler = Executors.newSingleThreadScheduledExecutor(
                runnable -> {
                    Thread thread = new Thread(
                            runnable,
                            "worker-liveness-monitor"
                    );
                    thread.setDaemon(true);
                    return thread;
                }
        );

        scheduler.scheduleWithFixedDelay(
                this::checkWorkersSafely,
                0,
                checkIntervalMillis,
                TimeUnit.MILLISECONDS
        );
    }

    public void checkNow() {
        List<Worker> unhealthyWorkers =
                unhealthyWorkerSupplier.get();

        for (Worker worker : unhealthyWorkers) {
            unhealthyWorkerHandler.accept(worker);
        }
    }

    private void checkWorkersSafely() {
        try {
            checkNow();
        } catch (Exception exception) {
            System.err.println(
                    "Worker liveness check failed: "
                            + exception.getMessage()
            );
        }
    }

    public synchronized boolean isRunning() {
        return scheduler != null && !scheduler.isShutdown();
    }

    @Override
    public synchronized void close() {
        if (scheduler == null) {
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
