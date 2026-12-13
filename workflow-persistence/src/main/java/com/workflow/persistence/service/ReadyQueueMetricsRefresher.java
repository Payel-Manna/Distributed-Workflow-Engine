
package com.workflow.persistence.service;

import com.workflow.observability.WorkflowMetrics;
import com.workflow.persistence.repository.TaskExecutionRepository;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ReadyQueueMetricsRefresher implements AutoCloseable {

    private final TaskExecutionRepository taskRepository;
    private final WorkflowMetrics metrics;
    private final Duration refreshInterval;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(
                        runnable,
                        "ready-queue-metrics"
                );
                thread.setDaemon(true);
                return thread;
            });

    private final AtomicBoolean started = new AtomicBoolean(false);

    public ReadyQueueMetricsRefresher(
            TaskExecutionRepository taskRepository,
            WorkflowMetrics metrics,
            Duration refreshInterval
    ) {
        this.taskRepository = Objects.requireNonNull(taskRepository);
        this.metrics = Objects.requireNonNull(metrics);
        this.refreshInterval = Objects.requireNonNull(refreshInterval);

        if (refreshInterval.isZero() || refreshInterval.isNegative()) {
            throw new IllegalArgumentException(
                    "Refresh interval must be positive"
            );
        }
    }

    public void refreshNow() throws SQLException {
        long queueDepth =
                taskRepository.countEligibleReadyTasks(Instant.now());

        metrics.setReadyQueueDepth(queueDepth);
    }

    public void start() {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException(
                    "Queue metrics refresher is already started"
            );
        }

        long intervalMillis = Math.max(
                1,
                refreshInterval.toMillis()
        );

        scheduler.scheduleWithFixedDelay(
                () -> {
                    try {
                        refreshNow();
                    } catch (Exception exception) {
                        // Keep the last known gauge value if a query fails.
                        // The scheduler continues trying on the next interval.
                    }
                },
                0,
                intervalMillis,
                TimeUnit.MILLISECONDS
        );
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}

