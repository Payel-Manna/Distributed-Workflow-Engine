
package com.workflow.persistence.service;

import com.workflow.core.execution.TaskCancellationToken;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.time.Instant;

public final class WorkflowCancellationMonitor {

    private static final long POLL_INTERVAL_MILLIS = 100;

    private final WorkflowExecutionRepository workflowRepository;

    public WorkflowCancellationMonitor(
            WorkflowExecutionRepository workflowRepository
    ) {
        this.workflowRepository = Objects.requireNonNull(
                workflowRepository,
                "workflowRepository must not be null"
        );
    }

    public Session start(
            UUID workflowExecutionId,
            TaskCancellationToken token
    ) {
        Objects.requireNonNull(
                workflowExecutionId,
                "workflowExecutionId must not be null"
        );

        Objects.requireNonNull(
                token,
                "token must not be null"
        );

        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor(runnable -> {
                    Thread thread = new Thread(
                            runnable,
                            "workflow-cancellation-" + workflowExecutionId
                    );
                    thread.setDaemon(true);
                    return thread;
                });

        Runnable checkCancellation = () -> {

            if (token.isCancellationRequested()) {
                return;
            }

            try {
                WorkflowExecutionData workflow =
                        workflowRepository.findById(workflowExecutionId)
                                .orElse(null);

                if (workflow == null) {
                    token.cancel(
                            "Workflow execution no longer exists"
                    );
                    return;
                }

                if ("CANCELLING".equals(workflow.status())
        || "CANCELLED".equals(workflow.status())) {

    token.cancel("Workflow cancellation requested");
    return;
}

Instant deadlineAt = workflow.deadlineAt();

if (deadlineAt != null
        && !Instant.now().isBefore(deadlineAt)) {

    token.cancel("Workflow deadline exceeded");
}

            } catch (SQLException | RuntimeException exception) {
                System.err.println(
                        "Failed to poll workflow cancellation status. "
                                + "workflow=" + workflowExecutionId
                                + ", error=" + exception.getMessage()
                );
            }
        };

        scheduler.scheduleWithFixedDelay(
                checkCancellation,
                0,
                POLL_INTERVAL_MILLIS,
                TimeUnit.MILLISECONDS
        );

        return new Session(scheduler);
    }

    public static final class Session implements AutoCloseable {

        private final ScheduledExecutorService scheduler;

        private Session(ScheduledExecutorService scheduler) {
            this.scheduler = scheduler;
        }

        @Override
        public void close() {
            scheduler.shutdownNow();

            try {
                if (!scheduler.awaitTermination(2, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException exception) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
}
