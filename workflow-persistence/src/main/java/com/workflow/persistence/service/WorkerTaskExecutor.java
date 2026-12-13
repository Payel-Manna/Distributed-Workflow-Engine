
package com.workflow.persistence.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.execution.TaskContext;
import com.workflow.core.execution.TaskHandler;
import com.workflow.core.execution.TaskResult;
import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerLeaseMapper;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.model.TaskDependencyData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.model.WorkerLeaseData;
import com.workflow.persistence.repository.TaskAttemptRepository;
import com.workflow.persistence.repository.TaskDependencyRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.worker.model.WorkerLease;
import com.workflow.persistence.service.LeaseRenewalService;
import com.workflow.observability.WorkflowMetrics;
import java.util.concurrent.TimeUnit;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public class WorkerTaskExecutor {

    private final DatabaseConnectionFactory connectionFactory;
    private final WorkflowExecutionRepository workflowRepository;
    private final TaskExecutionRepository taskRepository;
    private final TaskDependencyRepository dependencyRepository;
    private final TaskAttemptRepository attemptRepository;
    private final WorkerLeaseRepository leaseRepository;
    private final WorkflowDefinitionSerializer definitionSerializer;
    private final ObjectMapper objectMapper;
    private final Map<String, TaskHandler> handlers;
    private final LeaseRenewalService leaseRenewalService;
    private final WorkflowMetrics metrics;
    private final DistributedWorkflowLifecycleService workflowLifecycleService;

    public WorkerTaskExecutor(
        DatabaseConnectionFactory connectionFactory,
        WorkflowExecutionRepository workflowRepository,
        TaskExecutionRepository taskRepository,
        TaskDependencyRepository dependencyRepository,
        TaskAttemptRepository attemptRepository,
        WorkerLeaseRepository leaseRepository,
        WorkerLeaseService workerLeaseService,
        WorkflowDefinitionSerializer definitionSerializer,
        ObjectMapper objectMapper,
        Map<String, TaskHandler> handlers
) {
    this(
            connectionFactory,
            workflowRepository,
            taskRepository,
            dependencyRepository,
            attemptRepository,
            leaseRepository,
            workerLeaseService,
            definitionSerializer,
            objectMapper,
            handlers,
            null
    );
}
public WorkerTaskExecutor(
        DatabaseConnectionFactory connectionFactory,
        WorkflowExecutionRepository workflowRepository,
        TaskExecutionRepository taskRepository,
        TaskDependencyRepository dependencyRepository,
        TaskAttemptRepository attemptRepository,
        WorkerLeaseRepository leaseRepository,
        WorkerLeaseService workerLeaseService,
        WorkflowDefinitionSerializer definitionSerializer,
        ObjectMapper objectMapper,
        Map<String, TaskHandler> handlers,
        WorkflowMetrics metrics
) {
    this.connectionFactory = Objects.requireNonNull(connectionFactory);
    this.workflowRepository = Objects.requireNonNull(workflowRepository);
    this.taskRepository = Objects.requireNonNull(taskRepository);
    this.workflowLifecycleService =
        new DistributedWorkflowLifecycleService(
                workflowRepository,
                taskRepository
        );
    this.dependencyRepository = Objects.requireNonNull(dependencyRepository);
    this.attemptRepository = Objects.requireNonNull(attemptRepository);
    this.leaseRepository = Objects.requireNonNull(leaseRepository);
    this.definitionSerializer = Objects.requireNonNull(definitionSerializer);
    this.objectMapper = Objects.requireNonNull(objectMapper);
    this.handlers = Map.copyOf(handlers);
    this.leaseRenewalService = new LeaseRenewalService(
            Objects.requireNonNull(workerLeaseService)
    );
    this.metrics = metrics;
}
    /**
     * Executes one task that has already been claimed by a worker.
     *
     * The handler executes outside the database transaction.
     * Task, attempt, and lease updates are committed atomically.
     *
     * Handler failures are persisted and do not escape this method.
     * Infrastructure and persistence failures are propagated.
     */
    public TaskExecutionData execute(
            TaskClaim claim,
            Instant now
    ) throws SQLException {

        Objects.requireNonNull(claim, "Task claim cannot be null");
        Objects.requireNonNull(now, "Execution time cannot be null");

        TaskExecutionData claimedTask = claim.taskExecution();

        WorkflowExecutionData workflowExecution =
                workflowRepository.findById(
                        claimedTask.workflowExecutionId()
                ).orElseThrow(() ->
                        new IllegalArgumentException(
                                "Workflow execution not found: "
                                        + claimedTask.workflowExecutionId()
                        )
                );

        WorkflowDefinition definition =
                definitionSerializer.deserialize(
                        workflowExecution.definitionJson()
                );

        TaskDefinition taskDefinition = definition.tasks()
                .stream()
                .filter(task ->
                        task.id().equals(claimedTask.taskId()))
                .findFirst()
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Task definition not found: "
                                        + claimedTask.taskId()
                        )
                );

        TaskContext context = buildTaskContext(
                workflowExecution,
                taskDefinition
        );
            
        if (metrics != null) {
          metrics.taskStarted();
        }

        long taskStartNanos = System.nanoTime();

        TaskResult result = null;
        Throwable failure = null;

LeaseRenewalService.Session renewalSession =
        leaseRenewalService.start(claim);

try {

    try {
        TaskHandler handler = handlers.get(claimedTask.taskId());

        if (handler == null) {
            throw new IllegalStateException(
                    "No handler registered for task: "
                            + claimedTask.taskId()
            );
        }

        result = Objects.requireNonNull(
                handler.execute(context),
                "Task handler returned null"
        );

    } catch (Exception exception) {
        failure = exception;
    }

} finally {
    renewalSession.stop();
      if (metrics != null) {
        metrics.recordTaskDuration(
                System.nanoTime() - taskStartNanos,
                TimeUnit.NANOSECONDS
        );
    }
}

// A worker that lost its lease must not persist an outcome.
renewalSession.throwIfLost();

TaskExecutionData updatedTask = persistOutcome(
        claim,
        result,
        failure,
        taskDefinition,
        now
);

if (metrics != null) {
    if (failure == null) {
        metrics.taskCompleted();
    } else {
        metrics.taskFailed();

        if ("READY".equals(updatedTask.status())) {
            metrics.taskRetried();
        }
    }
}

return updatedTask;

}

    private TaskContext buildTaskContext(
            WorkflowExecutionData workflowExecution,
            TaskDefinition taskDefinition
    ) throws SQLException {

        UUID workflowExecutionId = workflowExecution.id();

        List<TaskDependencyData> dependencies =
                dependencyRepository.findByWorkflowExecutionId(
                        workflowExecutionId
                );

        List<TaskExecutionData> executions =
                taskRepository.findByWorkflowExecutionId(
                        workflowExecutionId
                );

        Map<String, TaskExecutionData> executionsByTaskId =
                new HashMap<>();

        for (TaskExecutionData execution : executions) {
            executionsByTaskId.put(
                    execution.taskId(),
                    execution
            );
        }

        Map<String, TaskResult> dependencyResults =
                new HashMap<>();

        for (TaskDependencyData dependency : dependencies) {

            if (!dependency.taskId().equals(taskDefinition.id())) {
                continue;
            }

            String dependencyTaskId = dependency.dependsOnTaskId();

            TaskExecutionData dependencyExecution =
                    executionsByTaskId.get(dependencyTaskId);

            if (dependencyExecution == null) {
                throw new IllegalStateException(
                        "Dependency execution not found: "
                                + dependencyTaskId
                );
            }

            if (!"COMPLETED".equals(dependencyExecution.status())) {
                throw new IllegalStateException(
                        "Dependency is not completed: "
                                + dependencyTaskId
                );
            }

            Map<String, Object> outputs = deserializeOutputs(
                    dependencyExecution.outputJson()
            );

            dependencyResults.put(
                    dependencyTaskId,
                    TaskResult.of(outputs)
            );
        }

        return new TaskContext(
                workflowExecution.workflowId(),
                taskDefinition.id(),
                dependencyResults
        );
    }

    private Map<String, Object> deserializeOutputs(String outputJson) {

        if (outputJson == null || outputJson.isBlank()
                || "null".equals(outputJson)) {
            return Map.of();
        }

        try {
            Map<String, Object> outputs = objectMapper.readValue(
                    outputJson,
                    new TypeReference<Map<String, Object>>() {}
            );

            return outputs == null ? Map.of() : outputs;

        } catch (Exception exception) {
            throw new IllegalStateException(
                    "Could not deserialize dependency outputs",
                    exception
            );
        }
    }

    private TaskExecutionData persistOutcome(
            TaskClaim claim,
            TaskResult result,
            Throwable failure,
            TaskDefinition taskDefinition,
            Instant now
    ) throws SQLException {

        TaskExecutionData claimedTask = claim.taskExecution();
        TaskAttemptData claimedAttempt = claim.attempt();

        boolean succeeded = failure == null;

        String outputJson = null;
        String failureMessage = null;

        if (succeeded) {
            try {
                outputJson = objectMapper.writeValueAsString(
                        result.outputs()
                );
            } catch (Exception exception) {
                throw new IllegalStateException(
                        "Could not serialize task outputs",
                        exception
                );
            }
        } else {
            failureMessage = failure.getClass().getSimpleName()
                    + ": " + String.valueOf(failure.getMessage());
        }

        long attemptDuration = Math.max(
                0,
                Duration.between(
                        claimedAttempt.startedAt(),
                        now
                ).toMillis()
        );

        String attemptStatus = succeeded ? "COMPLETED" : "FAILED";

        TaskAttemptData completedAttempt = new TaskAttemptData(
                claimedAttempt.id(),
                claimedAttempt.taskExecutionId(),
                claimedAttempt.attemptNumber(),
                attemptStatus,
                claimedAttempt.workerId(),
                claimedAttempt.startedAt(),
                now,
                attemptDuration,
                failureMessage
        );

        TaskExecutionData updatedTask;

        if (succeeded) {

            updatedTask = new TaskExecutionData(
                    claimedTask.id(),
                    claimedTask.workflowExecutionId(),
                    claimedTask.taskId(),
                    "COMPLETED",
                    claimedAttempt.startedAt(),
                    now,
                    attemptDuration,
                    outputJson,
                    null,
                    claimedTask.version() + 1,
                    null
            );

        } else {

            RetryPolicy retryPolicy = taskDefinition.retryPolicy();

            boolean shouldRetry = retryPolicy.canRetry(
                    claimedAttempt.attemptNumber()
            );

            Instant retryAt = shouldRetry
                    ? now.plusMillis(
                            retryPolicy.delayBeforeNextAttempt(
                                    claimedAttempt.attemptNumber()
                            )
                    )
                    : null;

            updatedTask = new TaskExecutionData(
                    claimedTask.id(),
                    claimedTask.workflowExecutionId(),
                    claimedTask.taskId(),
                    shouldRetry ? "READY" : "FAILED",
                    shouldRetry ? null : claimedAttempt.startedAt(),
                    shouldRetry ? null : now,
                    shouldRetry ? null : attemptDuration,
                    claimedTask.outputJson(),
                    failureMessage,
                    claimedTask.version() + 1,
                    retryAt
            );
        }

        /*
         * Persist the task, attempt, and lease changes in one transaction.
         */
        try (Connection connection = connectionFactory.getConnection()) {

            connection.setAutoCommit(false);

            try {

                TaskExecutionData currentTask =
                        taskRepository.findByIdForUpdate(
                                connection,
                                claimedTask.id()
                        ).orElseThrow(() ->
                                new SQLException(
                                        "Task execution disappeared: "
                                                + claimedTask.id()
                                )
                        );

                if (!"RUNNING".equals(currentTask.status())) {
                    throw new SQLException(
                            "Task is no longer RUNNING: "
                                    + currentTask.id()
                    );
                }

                WorkerLeaseData leaseData =
                        leaseRepository.findByIdForUpdate(
                                connection,
                                claim.lease().id()
                        ).orElseThrow(() ->
                                new SQLException(
                                        "Worker lease disappeared: "
                                                + claim.lease().id()
                                )
                        );

                WorkerLease currentLease =
                        WorkerLeaseMapper.toDomain(leaseData);

                if (!currentLease.workerId().equals(
                        claimedAttemptWorkerId(claim))) {
                    throw new SQLException(
                            "Worker does not own this lease"
                    );
                }

                if (!currentLease.leaseToken().equals(
                        claim.lease().leaseToken())) {
                    throw new SQLException(
                            "Lease token does not match the claimed lease"
                    );
                }

                if (currentLease.isExpiredAt(now)) {
                    throw new SQLException(
                            "Worker lease expired before task completion"
                    );
                }

                WorkerLease releasedLease = currentLease.release(now);

                boolean taskUpdated = taskRepository.update(
                        connection,
                        updatedTask,
                        currentTask.version()
                );

                if (!taskUpdated) {
                    throw new SQLException(
                            "Could not update task execution: "
                                    + claimedTask.id()
                    );
                }

                attemptRepository.update(
                        connection,
                        completedAttempt
                );

               boolean leaseUpdated = leaseRepository.update(
        connection,
        WorkerLeaseMapper.toData(releasedLease),
        currentLease.version()
);

if (!leaseUpdated) {
    throw new SQLException(
            "Could not release worker lease: "
                    + currentLease.id()
    );
}

/*
 * Update downstream tasks and workflow status before commit.
 * All task, attempt, lease, and workflow changes are atomic.
 */
workflowLifecycleService.afterTaskOutcome(
        connection,
        claimedTask.workflowExecutionId(),
        updatedTask,
        now
);

connection.commit();
return updatedTask;

            } catch (SQLException | RuntimeException exception) {

                rollbackQuietly(connection, exception);
                throw exception;
            }
        }
    }

    private UUID claimedAttemptWorkerId(TaskClaim claim) {
        return claim.lease().workerId();
    }

    private static void rollbackQuietly(
            Connection connection,
            Throwable originalException
    ) {
        try {
            connection.rollback();
        } catch (SQLException rollbackException) {
            originalException.addSuppressed(rollbackException);
        }
    }
}
