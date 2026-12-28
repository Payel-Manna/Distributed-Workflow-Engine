
package com.workflow.persistence.repository;

import com.workflow.persistence.model.WorkflowExecutionData;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;
import java.time.Instant;
import java.util.List;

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

    /**
     * Atomically inserts a workflow only if its idempotency key
     * has not already been used.
     *
     * Returns true if inserted, false if the key already exists.
     */
    boolean insertIfAbsent(
            Connection connection,
            WorkflowExecutionData execution
    ) throws SQLException;

    Optional<WorkflowExecutionData> findByIdempotencyKey(
            Connection connection,
            String idempotencyKey
    ) throws SQLException;

    List<WorkflowExecutionData> findExpiredActiveWorkflows(
        Instant now,
        int limit
) throws SQLException;

default Optional<WorkflowExecutionData> findNextSchedulableWorkflow(
        Connection connection,
        Instant now
) throws SQLException {
    throw new UnsupportedOperationException(
            "Fair workflow scheduling is not supported by this repository"
    );
}

default void markScheduled(
        Connection connection,
        UUID workflowExecutionId,
        Instant scheduledAt
) throws SQLException {
    throw new UnsupportedOperationException(
            "Fair workflow scheduling is not supported by this repository"
    );
}
}
