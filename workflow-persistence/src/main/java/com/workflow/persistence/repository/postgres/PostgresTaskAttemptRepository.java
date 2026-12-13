
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.repository.TaskAttemptRepository;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public class PostgresTaskAttemptRepository
        implements TaskAttemptRepository {

    private final DatabaseConnectionFactory connectionFactory;

    public PostgresTaskAttemptRepository(
            DatabaseConnectionFactory connectionFactory
    ) {
        this.connectionFactory = connectionFactory;
    }

    private static final String INSERT_SQL = """
            INSERT INTO task_attempts (
                id,
                task_execution_id,
                attempt_number,
                status,
                worker_id,
                started_at,
                completed_at,
                duration_ms,
                error_message
            )
            VALUES (?, ?, ?, ?, ?, COALESCE(?, CURRENT_TIMESTAMP), ?, ?, ?)
            """;

    private static final String UPDATE_SQL = """
            UPDATE task_attempts
            SET
                status = ?,
                completed_at = ?,
                duration_ms = ?,
                error_message = ?
            WHERE id = ?
              AND status = 'RUNNING'
            """;

    private static final String FIND_BY_ID_SQL = """
            SELECT
                id,
                task_execution_id,
                attempt_number,
                status,
                worker_id,
                started_at,
                completed_at,
                duration_ms,
                error_message
            FROM task_attempts
            WHERE id = ?
            """;
    
     private static final String FIND_RUNNING_BY_TASK_FOR_UPDATE_SQL = """
        SELECT
            id,
            task_execution_id,
            attempt_number,
            status,
            worker_id,
            started_at,
            completed_at,
            duration_ms,
            error_message
        FROM task_attempts
        WHERE task_execution_id = ?
          AND status = 'RUNNING'
        ORDER BY attempt_number DESC
        LIMIT 1
        FOR UPDATE
        """;

    private static final String FIND_BY_TASK_EXECUTION_ID_SQL = """
            SELECT
                id,
                task_execution_id,
                attempt_number,
                status,
                worker_id,
                started_at,
                completed_at,
                duration_ms,
                error_message
            FROM task_attempts
            WHERE task_execution_id = ?
            ORDER BY attempt_number ASC
            """;

    private static final String FIND_BY_TASK_AND_ATTEMPT_NUMBER_SQL = """
            SELECT
                id,
                task_execution_id,
                attempt_number,
                status,
                worker_id,
                started_at,
                completed_at,
                duration_ms,
                error_message
            FROM task_attempts
            WHERE task_execution_id = ?
              AND attempt_number = ?
            """;
    
    private static final String FIND_LATEST_ATTEMPT_NUMBER_SQL = """
        SELECT COALESCE(MAX(attempt_number), 0)
        FROM task_attempts
        WHERE task_execution_id = ?
        """;
    
        @Override
public void save(TaskAttemptData attempt) throws SQLException {

    try (Connection connection = connectionFactory.getConnection()) {
        save(connection, attempt);
    }
}

/**
 * Inserts an attempt using a caller-managed transaction.
 *
 * Does not commit, rollback, or close the connection.
 */
@Override
public void save(
        Connection connection,
        TaskAttemptData attempt
) throws SQLException {

    if (connection == null || attempt == null) {
        throw new IllegalArgumentException(
                "Connection and attempt cannot be null"
        );
    }

    try (PreparedStatement statement =
                 connection.prepareStatement(INSERT_SQL)) {

        statement.setObject(1, attempt.id());
        statement.setObject(2, attempt.taskExecutionId());
        statement.setInt(3, attempt.attemptNumber());
        statement.setString(4, attempt.status());
        statement.setString(5, attempt.workerId());

        setInstant(statement, 6, attempt.startedAt());
        setInstant(statement, 7, attempt.completedAt());
        setNullableLong(statement, 8, attempt.durationMillis());

        statement.setString(9, attempt.errorMessage());

        statement.executeUpdate();
    }
}

    @Override
    public void update(TaskAttemptData attempt) throws SQLException {

        if ("RUNNING".equals(attempt.status())) {
            throw new IllegalArgumentException(
                    "An attempt update must have a terminal status"
            );
        }

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(UPDATE_SQL)) {

            statement.setString(1, attempt.status());
            setInstant(statement, 2, attempt.completedAt());
            setNullableLong(statement, 3, attempt.durationMillis());
            statement.setString(4, attempt.errorMessage());
            statement.setObject(5, attempt.id());

            int updatedRows = statement.executeUpdate();

            if (updatedRows != 1) {
                throw new SQLException(
                        "Could not update task attempt " + attempt.id()
                        + ". It may not exist or may no longer be RUNNING."
                );
            }
        }
    }
    
    /**
 * Updates a task attempt using a caller-managed transaction.
 *
 * Only RUNNING attempts can transition to a terminal status.
 * Does not commit, rollback, or close the connection.
 */
public void update(
        Connection connection,
        TaskAttemptData attempt
) throws SQLException {

    if (connection == null) {
        throw new IllegalArgumentException(
                "Connection cannot be null"
        );
    }

    if (attempt == null) {
        throw new IllegalArgumentException(
                "Attempt cannot be null"
        );
    }

    if ("RUNNING".equals(attempt.status())) {
        throw new IllegalArgumentException(
                "An attempt update must have a terminal status"
        );
    }

    try (PreparedStatement statement =
                 connection.prepareStatement(UPDATE_SQL)) {

        statement.setString(1, attempt.status());
        setInstant(statement, 2, attempt.completedAt());
        setNullableLong(statement, 3, attempt.durationMillis());
        statement.setString(4, attempt.errorMessage());
        statement.setObject(5, attempt.id());

        int updatedRows = statement.executeUpdate();

        if (updatedRows != 1) {
            throw new SQLException(
                    "Could not update task attempt " + attempt.id()
                    + ". It may not exist or may no longer be RUNNING."
            );
        }
    }
}

    @Override
    public Optional<TaskAttemptData> findById(UUID attemptId)
            throws SQLException {

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(FIND_BY_ID_SQL)) {

            statement.setObject(1, attemptId);

            try (ResultSet resultSet = statement.executeQuery()) {
                if (resultSet.next()) {
                    return Optional.of(mapRow(resultSet));
                }

                return Optional.empty();
            }
        }
    }

    @Override
    public List<TaskAttemptData> findByTaskExecutionId(
            UUID taskExecutionId
    ) throws SQLException {

        List<TaskAttemptData> attempts = new ArrayList<>();

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(
                             FIND_BY_TASK_EXECUTION_ID_SQL
                     )) {

            statement.setObject(1, taskExecutionId);

            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    attempts.add(mapRow(resultSet));
                }
            }
        }

        return attempts;
    }

    /**
 * Finds and locks the latest RUNNING attempt for a task.
 *
 * Must be called inside a caller-managed transaction.
 * The row remains locked until commit or rollback.
 */
public Optional<TaskAttemptData> findRunningByTaskExecutionIdForUpdate(
        Connection connection,
        UUID taskExecutionId
) throws SQLException {

    if (connection == null) {
        throw new IllegalArgumentException(
                "Connection cannot be null"
        );
    }

    try (PreparedStatement statement =
                 connection.prepareStatement(
                         FIND_RUNNING_BY_TASK_FOR_UPDATE_SQL
                 )) {

        statement.setObject(1, taskExecutionId);

        try (ResultSet resultSet = statement.executeQuery()) {
            if (!resultSet.next()) {
                return Optional.empty();
            }

            return Optional.of(mapRow(resultSet));
        }
    }
}


    @Override
    public Optional<TaskAttemptData>
    findByTaskExecutionIdAndAttemptNumber(
            UUID taskExecutionId,
            int attemptNumber
    ) throws SQLException {

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(
                             FIND_BY_TASK_AND_ATTEMPT_NUMBER_SQL
                     )) {

            statement.setObject(1, taskExecutionId);
            statement.setInt(2, attemptNumber);

            try (ResultSet resultSet = statement.executeQuery()) {
                if (resultSet.next()) {
                    return Optional.of(mapRow(resultSet));
                }

                return Optional.empty();
            }
        }
    }
     
         @Override
public int findLatestAttemptNumber(
        Connection connection,
        UUID taskExecutionId
) throws SQLException {

    if (connection == null || taskExecutionId == null) {
        throw new IllegalArgumentException(
                "Connection and task execution ID cannot be null"
        );
    }

    try (PreparedStatement statement =
                 connection.prepareStatement(
                         FIND_LATEST_ATTEMPT_NUMBER_SQL
                 )) {

        statement.setObject(1, taskExecutionId);

        try (ResultSet resultSet = statement.executeQuery()) {
            if (!resultSet.next()) {
                throw new SQLException(
                        "Could not determine latest attempt number"
                );
            }

            return resultSet.getInt(1);
        }
    }
}
    private TaskAttemptData mapRow(ResultSet resultSet)
            throws SQLException {

        return new TaskAttemptData(
                resultSet.getObject("id", UUID.class),
                resultSet.getObject("task_execution_id", UUID.class),
                resultSet.getInt("attempt_number"),
                resultSet.getString("status"),
                resultSet.getString("worker_id"),
                getInstant(resultSet, "started_at"),
                getInstant(resultSet, "completed_at"),
                getNullableLong(resultSet, "duration_ms"),
                resultSet.getString("error_message")
        );
    }

    private static void setInstant(
            PreparedStatement statement,
            int index,
            Instant instant
    ) throws SQLException {

        if (instant == null) {
            statement.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE);
        } else {
            statement.setObject(
                    index,
                    OffsetDateTime.ofInstant(instant, ZoneOffset.UTC)
            );
        }
    }

    private static Instant getInstant(
            ResultSet resultSet,
            String column
    ) throws SQLException {

        OffsetDateTime value =
                resultSet.getObject(column, OffsetDateTime.class);

        return value == null ? null : value.toInstant();
    }

    private static void setNullableLong(
            PreparedStatement statement,
            int index,
            Long value
    ) throws SQLException {

        if (value == null) {
            statement.setNull(index, Types.BIGINT);
        } else {
            statement.setLong(index, value);
        }
    }

    private static Long getNullableLong(
            ResultSet resultSet,
            String column
    ) throws SQLException {

        long value = resultSet.getLong(column);

        return resultSet.wasNull() ? null : value;
    }
}
