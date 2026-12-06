package com.workflow.persistence.repository;

import com.workflow.persistence.model.TaskExecutionData;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TaskExecutionRepository {

    void save(TaskExecutionData taskExecution) throws SQLException;

    Optional<TaskExecutionData> findById(UUID taskExecutionId)
            throws SQLException;

    Optional<TaskExecutionData> findByIdForUpdate(
            Connection connection,
            UUID taskExecutionId
    ) throws SQLException;

    List<TaskExecutionData> findByWorkflowExecutionId(
            UUID workflowExecutionId
    ) throws SQLException;

    boolean update(
            TaskExecutionData taskExecution,
            long expectedVersion
    ) throws SQLException;

    boolean update(
            Connection connection,
            TaskExecutionData taskExecution,
            long expectedVersion
    ) throws SQLException;
}