
package com.workflow.persistence.repository;

import com.workflow.persistence.model.WorkflowExecutionData;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

public interface WorkflowExecutionRepository {

    void save(WorkflowExecutionData execution) throws SQLException;

    Optional<WorkflowExecutionData> findById(UUID executionId)
            throws SQLException;

    Optional<WorkflowExecutionData> findByIdForUpdate(
            Connection connection,
            UUID executionId
    ) throws SQLException;

    boolean update(
            WorkflowExecutionData execution,
            long expectedVersion
    ) throws SQLException;

    boolean update(
            Connection connection,
            WorkflowExecutionData execution,
            long expectedVersion
    ) throws SQLException;
}
