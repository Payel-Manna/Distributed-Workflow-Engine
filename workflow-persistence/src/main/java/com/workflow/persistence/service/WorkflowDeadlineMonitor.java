
package com.workflow.persistence.service;

import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class WorkflowDeadlineMonitor implements AutoCloseable {

    private static final int DEFAULT_BATCH_SIZE = 100;

    private final WorkflowExecutionRepository workflowRepository;
    private final WorkflowCancellationService cancellationService;
    private final Duration pollInterval;
    private final int batchSize;

    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean started = new AtomicBoolean(false);

    public WorkflowDeadlineMonitor(
            WorkflowExecutionRepository workflowRepository,
            WorkflowCancellationService cancellationService
    ) {
        this(
                workflowRepository,
                cancellationService,
                Duration.ofMillis(500),
                DEFAULT_BATCH_SIZE
        );
    }

    public WorkflowDeadlineMonitor(
            WorkflowExecutionRepository workflowRepository,
            WorkflowCancellationService cancellationService,
            Duration pollInterval,
            int batchSize
    ) {
        this.workflowRepository = Objects.requireNonNull(workflowRepository);
        this.cancellationService = Objects.requireNonNull(cancellationService);
        this.pollInterval = Objects.requireNonNull(pollInterval);

        if (pollInterval.isZero() || pollInterval.isNegative()) {
            throw new IllegalArgumentException(
                    "Poll interval must be positive"
            );
        }

        if (batchSize <= 0) {
            throw new IllegalArgumentException(
                    "Batch size must be positive"
            );
        }

        this.batchSize = batchSize;

        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "workflow-deadline-monitor");
            thread.setDaemon(true);
            return thread;
        });
    }

    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }

        long intervalMillis = Math.max(1, pollInterval.toMillis());

        scheduler.scheduleWithFixedDelay(
                this::checkExpiredWorkflows,
                0,
                intervalMillis,
                TimeUnit.MILLISECONDS
        );

        System.out.println(
                "Workflow deadline monitor started. Poll interval: "
                        + intervalMillis + " ms"
        );
    }

    public void checkExpiredWorkflows() {
        try {
            List<WorkflowExecutionData> expiredWorkflows =
                    workflowRepository.findExpiredActiveWorkflows(
                            Instant.now(),
                            batchSize
                    );

            for (WorkflowExecutionData workflow : expiredWorkflows) {
                try {
                    cancellationService.cancel(workflow.id());

                    System.out.println(
                            "Deadline cancellation requested for workflow "
                                    + workflow.id()
                    );

                } catch (WorkflowCancellationService.WorkflowExecutionNotFoundException
                         | WorkflowCancellationService.WorkflowCancellationConflictException exception) {

                    // Another thread may have completed or cancelled it.
                    System.out.println(
                            "Skipping deadline cancellation for workflow "
                                    + workflow.id() + ": " + exception.getMessage()
                    );

                } catch (Exception exception) {
                    System.err.println(
                            "Failed to cancel expired workflow "
                                    + workflow.id() + ": "
                                    + exception.getMessage()
                    );
                }
            }

        } catch (SQLException exception) {
            System.err.println(
                    "Failed to query expired workflows: "
                            + exception.getMessage()
            );
        }
    }

    @Override
    public void close() {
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
