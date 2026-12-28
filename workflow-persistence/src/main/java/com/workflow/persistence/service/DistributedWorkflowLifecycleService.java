
package com.workflow.persistence.service;

import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class DistributedWorkflowLifecycleService {

    private final WorkflowExecutionRepository workflowRepository;
    private final TaskExecutionRepository taskRepository;

    public DistributedWorkflowLifecycleService(
            WorkflowExecutionRepository workflowRepository,
            TaskExecutionRepository taskRepository
    ) {
        this.workflowRepository = Objects.requireNonNull(workflowRepository);
        this.taskRepository = Objects.requireNonNull(taskRepository);
    }

    public void afterTaskOutcome(
            Connection connection,
            UUID workflowExecutionId,
            TaskExecutionData updatedTask,
            Instant now
    ) throws SQLException {

        Objects.requireNonNull(connection);
        Objects.requireNonNull(workflowExecutionId);
        Objects.requireNonNull(updatedTask);
        Objects.requireNonNull(now);

        WorkflowExecutionData workflow =
                workflowRepository.findByIdForUpdate(
                        connection,
                        workflowExecutionId
                ).orElseThrow(() ->
                        new SQLException(
                                "Workflow execution not found: "
                                        + workflowExecutionId
                        )
                );

        if (isTerminalWorkflow(workflow.status())) {
            return;
        }

        List<TaskExecutionData> tasks =
                taskRepository.findByWorkflowExecutionId(
                        connection,
                        workflowExecutionId
                );

        if (tasks.isEmpty()) {
            throw new SQLException(
                    "Workflow has no task executions: " + workflowExecutionId
            );
        }

        /*
         * Cancellation takes precedence over normal DAG lifecycle handling.
         * Never activate dependants or propagate ordinary failure while
         * cancellation is in progress.
         */
        if ("CANCELLING".equals(workflow.status())) {

            boolean hasRunningTasks = tasks.stream()
                    .anyMatch(task -> "RUNNING".equals(task.status()));

            if (!hasRunningTasks) {
                updateWorkflow(
                        connection,
                        workflow,
                        "CANCELLED",
                        now
                );
            }

            return;
        }
        

                 /*
         * PAUSING prevents downstream task activation.
         * Running tasks are allowed to finish normally.
         */
        if ("PAUSING".equals(workflow.status())) {

            boolean hasRunningTasks = tasks.stream()
                    .anyMatch(task -> "RUNNING".equals(task.status()));

            if (hasRunningTasks) {
                return;
            }

            boolean allTerminal = tasks.stream()
                    .allMatch(task -> isTerminalTask(task.status()));

            if (allTerminal) {
                boolean hasFailure = tasks.stream()
                        .anyMatch(task ->
                                "FAILED".equals(task.status())
                                        || "BLOCKED".equals(task.status())
                        );

                updateWorkflow(
                        connection,
                        workflow,
                        hasFailure ? "FAILED" : "COMPLETED",
                        now
                );
            } else {
                updateWorkflow(
                        connection,
                        workflow,
                        "PAUSED",
                        null
                );
            }

            return;
        }
        
        if ("FAILED".equals(updatedTask.status())) {
            taskRepository.blockDependentTasks(
                    connection,
                    workflowExecutionId,
                    updatedTask.taskId(),
                    now
            );

        } else if ("COMPLETED".equals(updatedTask.status())) {
            taskRepository.activateEligiblePendingTasks(
                    connection,
                    workflowExecutionId
            );
        }

        tasks = taskRepository.findByWorkflowExecutionId(
                connection,
                workflowExecutionId
        );

        boolean allTerminal = tasks.stream()
                .allMatch(task -> isTerminalTask(task.status()));

        if (!allTerminal) {
            return;
        }

        boolean hasFailure = tasks.stream()
                .anyMatch(task ->
                        "FAILED".equals(task.status())
                                || "BLOCKED".equals(task.status())
                );

        String finalStatus = hasFailure ? "FAILED" : "COMPLETED";

        updateWorkflow(
                connection,
                workflow,
                finalStatus,
                now
        );
    }

    private boolean isTerminalWorkflow(String status) {
        return "COMPLETED".equals(status)
                || "FAILED".equals(status)
                || "CANCELLED".equals(status);
    }

    private boolean isTerminalTask(String status) {
        return "COMPLETED".equals(status)
                || "FAILED".equals(status)
                || "BLOCKED".equals(status)
                || "CANCELLED".equals(status);
    }

    private void updateWorkflow(
            Connection connection,
            WorkflowExecutionData current,
            String status,
            Instant completedAt
    ) throws SQLException {

        WorkflowExecutionData updated =
        new WorkflowExecutionData(
                current.id(),
                current.workflowId(),
                status,
                current.definitionJson(),
                current.createdAt(),
                current.startedAt() == null
                        ? current.createdAt()
                        : current.startedAt(),
                completedAt,
                current.deadlineAt(),
                current.maxObservedConcurrency(),
                current.version() + 1,
                current.idempotencyKey(),
                current.requestHash()
        );
        boolean success = workflowRepository.update(
                connection,
                updated,
                current.version()
        );

        if (!success) {
            throw new SQLException(
                    "Concurrent workflow update detected: " + current.id()
            );
        }
    }
}
