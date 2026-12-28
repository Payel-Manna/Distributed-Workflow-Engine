
package com.workflow.persistence.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.execution.TaskResult;
import com.workflow.core.execution.WorkflowLifecycleListener;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

import java.sql.SQLException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;


public final class PostgresWorkflowLifecycleListener
        implements WorkflowLifecycleListener {

    private final WorkflowPersistenceContext context;
    private final WorkflowExecutionRepository workflowRepository;
    private final TaskExecutionRepository taskRepository;
    private final ObjectMapper objectMapper;

    public PostgresWorkflowLifecycleListener(
            WorkflowPersistenceContext context,
            WorkflowExecutionRepository workflowRepository,
            TaskExecutionRepository taskRepository,
            ObjectMapper objectMapper
    ) {
        this.context = Objects.requireNonNull(context);
        this.workflowRepository = Objects.requireNonNull(workflowRepository);
        this.taskRepository = Objects.requireNonNull(taskRepository);
        this.objectMapper = Objects.requireNonNull(objectMapper);
    }

    @Override
    public void onWorkflowStarted(Instant startedAt) {
        updateWorkflow(current -> new WorkflowExecutionData(
                current.id(),
                current.workflowId(),
                "RUNNING",
                current.definitionJson(),
                current.createdAt(),
                startedAt,
                null,
                current.maxObservedConcurrency(),
                current.version() + 1,
                current.idempotencyKey(),
                current.requestHash()
        ));
    }

    @Override
    public void onTaskReady(String taskId) {
        updateTask(taskId, current -> new TaskExecutionData(
                current.id(),
                current.workflowExecutionId(),
                current.taskId(),
                "READY",
                current.startedAt(),
                current.completedAt(),
                current.durationMillis(),
                current.outputJson(),
                current.failureMessage(),
                current.version() + 1,
                current.nextRetryAt(),
                current.priority()
        ));
    }

    @Override
    public void onTaskStarted(String taskId, Instant startedAt) {
        updateTask(taskId, current -> new TaskExecutionData(
                current.id(),
                current.workflowExecutionId(),
                current.taskId(),
                "RUNNING",
                startedAt,
                null,
                null,
                current.outputJson(),
                null,
                current.version() + 1,
                current.nextRetryAt(),
                current.priority()
        ));
    }

    @Override
    public void onTaskCompleted(
            String taskId,
            Instant completedAt,
            long durationMillis,
            TaskResult result
    ) {
        Objects.requireNonNull(result, "Task result cannot be null");

        String outputJson = serializeOutputs(result);

        updateTask(taskId, current -> new TaskExecutionData(
                current.id(),
                current.workflowExecutionId(),
                current.taskId(),
                "COMPLETED",
                current.startedAt(),
                completedAt,
                durationMillis,
                outputJson,
                null,
                current.version() + 1,
                null,
                current.priority()
        ));
    }

    @Override
    public void onTaskFailed(
            String taskId,
            Instant completedAt,
            long durationMillis,
            String failureMessage
    ) {
        updateTask(taskId, current -> new TaskExecutionData(
                current.id(),
                current.workflowExecutionId(),
                current.taskId(),
                "FAILED",
                current.startedAt(),
                completedAt,
                durationMillis,
                current.outputJson(),
                failureMessage,
                current.version() + 1,
                null,
                current.priority()
        ));
    }

    @Override
    public void onTaskBlocked(String taskId, Instant completedAt) {
        updateTask(taskId, current -> new TaskExecutionData(
                current.id(),
                current.workflowExecutionId(),
                current.taskId(),
                "BLOCKED",
                current.startedAt(),
                completedAt,
                current.durationMillis(),
                current.outputJson(),
                current.failureMessage(),
                current.version() + 1,
                null,
                current.priority()
        ));
    }

    @Override
    public void onWorkflowCompleted(
            Instant completedAt,
            int maxObservedConcurrency
    ) {
        updateWorkflow(current -> new WorkflowExecutionData(
                current.id(),
                current.workflowId(),
                "COMPLETED",
                current.definitionJson(),
                current.createdAt(),
                current.startedAt(),
                completedAt,
                maxObservedConcurrency,
                current.version() + 1,
                current.idempotencyKey(),
                current.requestHash()
        ));
    }

    @Override
    public void onWorkflowFailed(
            Instant completedAt,
            int maxObservedConcurrency
    ) {
        updateWorkflow(current -> new WorkflowExecutionData(
                current.id(),
                current.workflowId(),
                "FAILED",
                current.definitionJson(),
                current.createdAt(),
                current.startedAt(),
                completedAt,
                maxObservedConcurrency,
                current.version() + 1,
                current.idempotencyKey(),
                current.requestHash()
        ));
    }

    private void updateTask(String taskId, TaskUpdater updater) {
        UUID taskExecutionId = context.taskExecutionId(taskId);

        try {
            TaskExecutionData current = taskRepository
                    .findById(taskExecutionId)
                    .orElseThrow(() -> new IllegalStateException(
                            "Task execution not found: " + taskExecutionId
                    ));

            TaskExecutionData updated = updater.apply(current);

            boolean success = taskRepository.update(
                    updated,
                    current.version()
            );

            if (!success) {
                throw new OptimisticLockException(
                        "Concurrent task execution update detected: "
                                + taskExecutionId
                );
            }

        } catch (SQLException exception) {
            throw new LifecyclePersistenceException(
                    "Failed to persist task lifecycle event: " + taskId,
                    exception
            );
        }
    }

    private void updateWorkflow(WorkflowUpdater updater) {
        UUID workflowExecutionId = context.workflowExecutionId();

        try {
            WorkflowExecutionData current = workflowRepository
                    .findById(workflowExecutionId)
                    .orElseThrow(() -> new IllegalStateException(
                            "Workflow execution not found: "
                                    + workflowExecutionId
                    ));

            WorkflowExecutionData updated = updater.apply(current);

            boolean success = workflowRepository.update(
                    updated,
                    current.version()
            );

            if (!success) {
                throw new OptimisticLockException(
                        "Concurrent workflow execution update detected: "
                                + workflowExecutionId
                );
            }

        } catch (SQLException exception) {
            throw new LifecyclePersistenceException(
                    "Failed to persist workflow lifecycle event: "
                            + workflowExecutionId,
                    exception
            );
        }
    }

    private String serializeOutputs(TaskResult result) {
        try {
            return objectMapper.writeValueAsString(result.outputs());
        } catch (JsonProcessingException exception) {
            throw new LifecyclePersistenceException(
                    "Failed to serialize task outputs",
                    exception
            );
        }
    }

    @FunctionalInterface
    private interface TaskUpdater {
        TaskExecutionData apply(TaskExecutionData current);
    }

    @FunctionalInterface
    private interface WorkflowUpdater {
        WorkflowExecutionData apply(WorkflowExecutionData current);
    }

    public static final class OptimisticLockException
            extends RuntimeException {

        public OptimisticLockException(String message) {
            super(message);
        }
    }

    public static final class LifecyclePersistenceException
            extends RuntimeException {

        public LifecyclePersistenceException(
                String message,
                Throwable cause
        ) {
            super(message, cause);
        }
    }
}
