
package com.workflow.persistence.repository;

import com.workflow.persistence.model.TaskExecutionData;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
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

    Optional<TaskExecutionData> findNextEligibleReadyTaskForUpdate(
            Connection connection,
            Instant now
    ) throws SQLException;

    Optional<TaskExecutionData> findNextEligibleReadyTask(
        Connection connection,
        Instant now
) throws SQLException;
Optional<TaskExecutionData> findNextEligibleReadyTaskForUpdate(
        Connection connection,
        Instant now,
        UUID workflowExecutionId
) throws SQLException;

    List<TaskExecutionData> findByWorkflowExecutionId(
            UUID workflowExecutionId
    ) throws SQLException;

    List<TaskExecutionData> findByWorkflowExecutionId(
            Connection connection,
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

    long countEligibleReadyTasks(Instant now) throws SQLException;

    int countRunningByWorkflowExecutionId(
            Connection connection,
            UUID workflowExecutionId
    ) throws SQLException;

    int activateEligiblePendingTasks(
            Connection connection,
            UUID workflowExecutionId
    ) throws SQLException;

    int blockUnstartedTasks(
            Connection connection,
            UUID workflowExecutionId,
            Instant completedAt
    ) throws SQLException;

    int blockDependentTasks(
            Connection connection,
            UUID workflowExecutionId,
            String failedTaskId,
            Instant completedAt
    ) throws SQLException;
    
}
