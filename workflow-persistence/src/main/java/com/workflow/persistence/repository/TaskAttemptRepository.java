
package com.workflow.persistence.repository;

import com.workflow.persistence.model.TaskAttemptData;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TaskAttemptRepository {

    void save(TaskAttemptData attempt) throws SQLException;

    void save(
            Connection connection,
            TaskAttemptData attempt
    ) throws SQLException;

    void update(TaskAttemptData attempt) throws SQLException;

    void update(
            Connection connection,
            TaskAttemptData attempt
    ) throws SQLException;

    Optional<TaskAttemptData> findById(UUID attemptId)
            throws SQLException;

    List<TaskAttemptData> findByTaskExecutionId(UUID taskExecutionId)
            throws SQLException;

    Optional<TaskAttemptData> findRunningByTaskExecutionIdForUpdate(
            Connection connection,
            UUID taskExecutionId
    ) throws SQLException;

    Optional<TaskAttemptData> findByTaskExecutionIdAndAttemptNumber(
            UUID taskExecutionId,
            int attemptNumber
    ) throws SQLException;

    int findLatestAttemptNumber(
            Connection connection,
            UUID taskExecutionId
    ) throws SQLException;
}
