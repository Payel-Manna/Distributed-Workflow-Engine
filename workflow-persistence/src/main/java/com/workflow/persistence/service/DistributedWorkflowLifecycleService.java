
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

    /**
     * Called inside the same transaction that persists a task outcome.
     *
     * The workflow row lock serializes lifecycle decisions across workers.
     */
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

        // Serialize all lifecycle decisions for this workflow.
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

        // Do not modify a workflow that has already reached a terminal state.
        if (isTerminal(workflow.status())) {
            return;
        }

        if ("FAILED".equals(updatedTask.status())) {

            // Only block tasks that depend on this failed task.
            taskRepository.blockDependentTasks(
                    connection,
                    workflowExecutionId,
                    updatedTask.taskId(),
                    now
            );

        } else if ("COMPLETED".equals(updatedTask.status())) {

            // A completed task may unlock its downstream tasks.
            taskRepository.activateEligiblePendingTasks(
                    connection,
                    workflowExecutionId
            );
        }

        List<TaskExecutionData> tasks =
                taskRepository.findByWorkflowExecutionId(
                        connection,
                        workflowExecutionId
                );

        if (tasks.isEmpty()) {
            throw new SQLException(
                    "Workflow has no task executions: "
                            + workflowExecutionId
            );
        }

        boolean allTerminal = tasks.stream()
                .allMatch(task -> isTerminal(task.status()));

        // Other independent tasks may still be RUNNING or READY.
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

    private boolean isTerminal(String status) {
        return "COMPLETED".equals(status)
                || "FAILED".equals(status)
                || "BLOCKED".equals(status);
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
                        current.maxObservedConcurrency(),
                        current.version() + 1
                );

        boolean success = workflowRepository.update(
                connection,
                updated,
                current.version()
        );

        if (!success) {
            throw new SQLException(
                    "Concurrent workflow update detected: "
                            + current.id()
            );
        }
    }
}
