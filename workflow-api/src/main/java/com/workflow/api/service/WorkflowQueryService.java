package com.workflow.api.service;

import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;

import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class WorkflowQueryService {

    private final PostgresWorkflowExecutionRepository workflowRepository;
    private final PostgresTaskExecutionRepository taskRepository;

    public WorkflowQueryService(
            PostgresWorkflowExecutionRepository workflowRepository,
            PostgresTaskExecutionRepository taskRepository
    ) {
        this.workflowRepository = Objects.requireNonNull(workflowRepository);
        this.taskRepository = Objects.requireNonNull(taskRepository);
    }

    public Optional<WorkflowExecutionData> getWorkflow(UUID executionId)
            throws SQLException {
        return workflowRepository.findById(executionId);
    }

    public List<TaskExecutionData> getTasks(UUID executionId) {
        return taskRepository.findByWorkflowExecutionId(executionId);
    }
}
