
package com.workflow.persistence.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.execution.TaskCancellationToken;
import com.workflow.core.execution.TaskContext;
import com.workflow.core.execution.TaskHandler;
import com.workflow.core.execution.TaskResult;
import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.observability.WorkflowMetrics;
import com.workflow.observability.WorkflowTracing;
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

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;

public class WorkerTaskExecutor {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(WorkerTaskExecutor.class);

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
    private final WorkflowTracing tracing;

    private final DistributedWorkflowLifecycleService workflowLifecycleService;
    private final WorkflowCancellationMonitor cancellationMonitor;

    /**
     * Backward-compatible constructor without metrics or tracing.
     */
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
                null,
                null
        );
    }

    /**
     * Backward-compatible constructor with metrics but without tracing.
     */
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
                metrics,
                null
        );
    }

    /**
     * Full constructor with optional metrics and distributed tracing.
     */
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
            WorkflowMetrics metrics,
            WorkflowTracing tracing
    ) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
        this.workflowRepository = Objects.requireNonNull(workflowRepository);
        this.taskRepository = Objects.requireNonNull(taskRepository);
        this.dependencyRepository = Objects.requireNonNull(dependencyRepository);
        this.attemptRepository = Objects.requireNonNull(attemptRepository);
        this.leaseRepository = Objects.requireNonNull(leaseRepository);
        this.definitionSerializer = Objects.requireNonNull(definitionSerializer);
        this.objectMapper = Objects.requireNonNull(objectMapper);
        this.handlers = Map.copyOf(handlers);

        this.metrics = metrics;
        this.tracing = tracing;

        this.workflowLifecycleService =
                new DistributedWorkflowLifecycleService(
                        workflowRepository,
                        taskRepository
                );

        this.leaseRenewalService = new LeaseRenewalService(
                Objects.requireNonNull(workerLeaseService),
                metrics
        );

        this.cancellationMonitor =
                new WorkflowCancellationMonitor(workflowRepository);
    }

    /**
     * Production execution.
     *
     * Captures the actual completion timestamp after the handler finishes.
     */
    public TaskExecutionData execute(TaskClaim claim) throws SQLException {
        return executeInternal(claim, null, true);
    }

    /**
     * Deterministic execution, primarily useful for tests.
     */
    public TaskExecutionData execute(
            TaskClaim claim,
            Instant now
    ) throws SQLException {

        Objects.requireNonNull(now, "Execution time cannot be null");

        return executeInternal(claim, now, false);
    }

    private TaskExecutionData executeInternal(
            TaskClaim claim,
            Instant suppliedCompletionTime,
            boolean captureActualCompletionTime
    ) throws SQLException {

        if (metrics != null) {
            metrics.taskExecutionStarted();
        }

        try {
            return executeInternalMeasured(
                    claim,
                    suppliedCompletionTime,
                    captureActualCompletionTime
            );
        } finally {
            if (metrics != null) {
                metrics.taskExecutionFinished();
            }
        }
    }

    private TaskExecutionData executeInternalMeasured(
            TaskClaim claim,
            Instant suppliedCompletionTime,
            boolean captureActualCompletionTime
    ) throws SQLException {

        Objects.requireNonNull(claim, "Task claim cannot be null");

        TaskExecutionData claimedTask = claim.taskExecution();

        // Start lease renewal before database preparation.
        LeaseRenewalService.Session renewalSession =
                leaseRenewalService.start(claim);

        try {
            WorkflowExecutionData workflowExecution =
                    workflowRepository.findById(
                            claimedTask.workflowExecutionId()
                    ).orElseThrow(() ->
                            new IllegalArgumentException(
                                    "Workflow execution not found: "
                                            + claimedTask.workflowExecutionId()
                            )
                    );

            Span taskSpan = tracing == null
                    ? null
                    : tracing.startSpan(
                            "workflow.task.execute",
                            workflowExecution.traceparent(),
                            workflowExecution.tracestate()
                    );

            try {
                return executeWithTracing(
                        claim,
                        claimedTask,
                        workflowExecution,
                        taskSpan,
                        renewalSession,
                        suppliedCompletionTime,
                        captureActualCompletionTime
                );
            } finally {
                MDC.clear();

                if (taskSpan != null) {
                    taskSpan.end();
                }
            }

        } finally {
            // Always release renewal resources.
            renewalSession.stop();
        }
    }

    /**
     * Executes the task with its tracing context active across:
     * dependency loading, handler execution, and outcome persistence.
     */
    private TaskExecutionData executeWithTracing(
            TaskClaim claim,
            TaskExecutionData claimedTask,
            WorkflowExecutionData workflowExecution,
            Span taskSpan,
            LeaseRenewalService.Session renewalSession,
            Instant suppliedCompletionTime,
            boolean captureActualCompletionTime
    ) throws SQLException {

        try (Scope ignored = taskSpan == null
                ? null
                : taskSpan.makeCurrent()) {

            populateLoggingContext(
                    claim,
                    claimedTask,
                    workflowExecution,
                    taskSpan
            );

            if (taskSpan != null) {
                taskSpan.setAttribute(
                        "workflow.id",
                        workflowExecution.workflowId()
                );
                taskSpan.setAttribute(
                        "workflow.execution.id",
                        workflowExecution.id().toString()
                );
                taskSpan.setAttribute(
                        "task.id",
                        claimedTask.taskId()
                );
                taskSpan.setAttribute(
                        "task.execution.id",
                        claimedTask.id().toString()
                );
                taskSpan.setAttribute(
                        "worker.id",
                        claim.lease().workerId().toString()
                );
                taskSpan.setAttribute(
                        "task.attempt",
                        (long) claim.attempt().attemptNumber()
                );
            }

            LOGGER.info(
                    "Task execution started: workflowExecutionId={}, taskId={}, attempt={}, workerId={}",
                    workflowExecution.id(),
                    claimedTask.taskId(),
                    claim.attempt().attemptNumber(),
                    claim.lease().workerId()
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

            TaskCancellationToken cancellationToken =
                    new TaskCancellationToken();

            TaskContext context = buildTaskContext(
                    workflowExecution,
                    taskDefinition,
                    cancellationToken
            );

            if (metrics != null) {
                metrics.taskStarted();
            }

            long taskStartNanos = System.nanoTime();

            TaskResult result = null;
            Throwable failure = null;

            /*
             * Monitor workflow status while the handler executes.
             */
            try (WorkflowCancellationMonitor.Session cancellationSession =
                         cancellationMonitor.start(
                                 workflowExecution.id(),
                                 cancellationToken
                         )) {

                try {
                    context.throwIfCancellationRequested();

                    TaskHandler handler =
                            handlers.get(claimedTask.taskId());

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

                    // Catch cancellation that arrived while the handler ran.
                    context.throwIfCancellationRequested();

                } catch (Exception exception) {
                    failure = exception;

                } finally {
                    if (metrics != null) {
                        metrics.recordTaskDuration(
                                System.nanoTime() - taskStartNanos,
                                TimeUnit.NANOSECONDS
                        );
                    }
                }
            }

            if (failure != null && taskSpan != null) {
                taskSpan.recordException(failure);
                taskSpan.setStatus(StatusCode.ERROR);
            }

            /*
             * Stop renewal before attempting to persist the outcome.
             */
            renewalSession.stop();

            /*
             * A worker that lost its lease must not persist an outcome.
             */
            renewalSession.throwIfLost();

            Instant completionTime = captureActualCompletionTime
                    ? Instant.now()
                    : suppliedCompletionTime;

            boolean cancellationRequested =
                    cancellationToken.isCancellationRequested()
                            || failure instanceof CancellationException;

            TaskExecutionData updatedTask = persistOutcome(
                    claim,
                    result,
                    failure,
                    taskDefinition,
                    completionTime,
                    cancellationRequested
            );

            if (cancellationRequested) {
                LOGGER.info(
                        "Task execution cancelled: workflowExecutionId={}, taskId={}, attempt={}",
                        workflowExecution.id(),
                        claimedTask.taskId(),
                        claim.attempt().attemptNumber()
                );
            } else if (failure == null) {
                LOGGER.info(
                        "Task execution completed: workflowExecutionId={}, taskId={}, attempt={}",
                        workflowExecution.id(),
                        claimedTask.taskId(),
                        claim.attempt().attemptNumber()
                );
            } else {
                LOGGER.warn(
                        "Task execution failed: workflowExecutionId={}, taskId={}, attempt={}, retryScheduled={}",
                        workflowExecution.id(),
                        claimedTask.taskId(),
                        claim.attempt().attemptNumber(),
                        "READY".equals(updatedTask.status())
                );
            }

            if (metrics != null) {
                if (cancellationRequested) {
                    // Cancellation is neither success nor ordinary failure.
                } else if (failure == null) {
                    metrics.taskCompleted();
                } else {
                    metrics.taskFailed();

                    if ("READY".equals(updatedTask.status())) {
                        metrics.taskRetried();
                    }
                }
            }

            return updatedTask;

        } catch (SQLException | RuntimeException | Error exception) {
            if (taskSpan != null) {
                taskSpan.recordException(exception);
                taskSpan.setStatus(StatusCode.ERROR);
            }

            throw exception;
        }
    }

    private void populateLoggingContext(
            TaskClaim claim,
            TaskExecutionData claimedTask,
            WorkflowExecutionData workflowExecution,
            Span taskSpan
    ) {
        MDC.put("workflowId", workflowExecution.workflowId());
        MDC.put(
                "workflowExecutionId",
                workflowExecution.id().toString()
        );
        MDC.put("taskId", claimedTask.taskId());
        MDC.put(
                "taskExecutionId",
                claimedTask.id().toString()
        );
        MDC.put(
                "workerId",
                claim.lease().workerId().toString()
        );
        MDC.put(
                "attemptNumber",
                Integer.toString(claim.attempt().attemptNumber())
        );

        if (taskSpan != null) {
            MDC.put(
                    "traceId",
                    taskSpan.getSpanContext().getTraceId()
            );
            MDC.put(
                    "spanId",
                    taskSpan.getSpanContext().getSpanId()
            );
        }
    }

    private TaskContext buildTaskContext(
            WorkflowExecutionData workflowExecution,
            TaskDefinition taskDefinition,
            TaskCancellationToken cancellationToken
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
                dependencyResults,
                cancellationToken
        );
    }

    private Map<String, Object> deserializeOutputs(String outputJson) {

        if (outputJson == null
                || outputJson.isBlank()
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
            Instant now,
            boolean cancellationRequested
    ) throws SQLException {

        TaskExecutionData claimedTask = claim.taskExecution();
        TaskAttemptData claimedAttempt = claim.attempt();

        boolean succeeded = failure == null;

        String outputJson = null;
        String failureMessage = null;

        if (succeeded && !cancellationRequested) {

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

        } else if (!cancellationRequested) {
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

        String attemptStatus = cancellationRequested
                ? "CANCELLED"
                : succeeded ? "COMPLETED" : "FAILED";

        TaskAttemptData completedAttempt = new TaskAttemptData(
                claimedAttempt.id(),
                claimedAttempt.taskExecutionId(),
                claimedAttempt.attemptNumber(),
                attemptStatus,
                claimedAttempt.workerId(),
                claimedAttempt.startedAt(),
                now,
                attemptDuration,
                cancellationRequested
                        ? "Workflow cancellation requested"
                        : failureMessage
        );

        TaskExecutionData updatedTask;

        if (cancellationRequested) {

            updatedTask = new TaskExecutionData(
                    claimedTask.id(),
                    claimedTask.workflowExecutionId(),
                    claimedTask.taskId(),
                    "CANCELLED",
                    claimedAttempt.startedAt(),
                    now,
                    attemptDuration,
                    claimedTask.outputJson(),
                    "Workflow cancellation requested",
                    claimedTask.version() + 1,
                    null,
                    claimedTask.priority()
            );

        } else if (succeeded) {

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
                    null,
                    claimedTask.priority()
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
                    retryAt,
                    claimedTask.priority()
            );
        }

        /*
         * Persist task, attempt, lease, and workflow lifecycle changes
         * in one transaction.
         */
        try (Connection connection = connectionFactory.getConnection()) {

            connection.setAutoCommit(false);

            try {

                // Step 1: Lock workflow FIRST.
                workflowRepository.findByIdForUpdate(
                        connection,
                        claimedTask.workflowExecutionId()
                ).orElseThrow(() ->
                        new SQLException(
                                "Workflow execution disappeared: "
                                        + claimedTask.workflowExecutionId()
                        )
                );

                // Step 2: Lock task SECOND.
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
