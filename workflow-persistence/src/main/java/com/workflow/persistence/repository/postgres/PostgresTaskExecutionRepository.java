
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.repository.TaskExecutionRepository;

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
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public class PostgresTaskExecutionRepository
        implements TaskExecutionRepository {

    private final DatabaseConnectionFactory connectionFactory;

    public PostgresTaskExecutionRepository(
            DatabaseConnectionFactory connectionFactory
    ) {
        this.connectionFactory = connectionFactory;
    }

    private static final String INSERT_SQL = """
            INSERT INTO task_executions (
                id,
                workflow_execution_id,
                task_id,
                status,
                started_at,
                completed_at,
                duration_ms,
                output_json,
                failure_message,
                version,
                next_retry_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb), ?, ?, ?)
            """;

    private static final String FIND_BY_ID_SQL = """
            SELECT
                id,
                workflow_execution_id,
                task_id,
                status,
                started_at,
                completed_at,
                duration_ms,
                output_json,
                failure_message,
                version,
                next_retry_at
            FROM task_executions
            WHERE id = ?
            """;

    private static final String FIND_BY_ID_FOR_UPDATE_SQL = """
            SELECT
                id,
                workflow_execution_id,
                task_id,
                status,
                started_at,
                completed_at,
                duration_ms,
                output_json,
                failure_message,
                version,
                next_retry_at
            FROM task_executions
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String FIND_BY_WORKFLOW_ID_SQL = """
            SELECT
                id,
                workflow_execution_id,
                task_id,
                status,
                started_at,
                completed_at,
                duration_ms,
                output_json,
                failure_message,
                version,
                next_retry_at
            FROM task_executions
            WHERE workflow_execution_id = ?
            ORDER BY task_id
            """;

    private static final String UPDATE_SQL = """
            UPDATE task_executions
            SET
                status = ?,
                started_at = ?,
                completed_at = ?,
                duration_ms = ?,
                output_json = CAST(? AS jsonb),
                failure_message = ?,
                next_retry_at = ?,
                version = version + 1
            WHERE id = ?
              AND version = ?
            """;

    @Override
    public void save(TaskExecutionData taskExecution) {
        Objects.requireNonNull(
                taskExecution,
                "Task execution cannot be null"
        );

        try (Connection connection = connectionFactory.getConnection()) {
            save(connection, taskExecution);
        } catch (SQLException exception) {
            throw new RuntimeException(
                    "Failed to save task execution: " + taskExecution.id(),
                    exception
            );
        }
    }

    /**
     * Saves a task execution using a caller-managed connection.
     *
     * Does not commit, rollback, or close the connection.
     */
    public void save(
            Connection connection,
            TaskExecutionData taskExecution
    ) throws SQLException {

        Objects.requireNonNull(connection, "Connection cannot be null");
        Objects.requireNonNull(
                taskExecution,
                "Task execution cannot be null"
        );

        try (PreparedStatement statement =
                     connection.prepareStatement(INSERT_SQL)) {

            statement.setObject(1, taskExecution.id());
            statement.setObject(2, taskExecution.workflowExecutionId());
            statement.setString(3, taskExecution.taskId());
            statement.setString(4, taskExecution.status());

            setInstant(statement, 5, taskExecution.startedAt());
            setInstant(statement, 6, taskExecution.completedAt());
            setNullableLong(statement, 7, taskExecution.durationMillis());

            statement.setString(
                    8,
                    normalizeJson(taskExecution.outputJson())
            );
            statement.setString(9, taskExecution.failureMessage());
            statement.setLong(10, taskExecution.version());
            setInstant(statement, 11, taskExecution.nextRetryAt());

            statement.executeUpdate();
        }
    }

    @Override
    public Optional<TaskExecutionData> findById(UUID id) {

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(FIND_BY_ID_SQL)) {

            statement.setObject(1, id);

            try (ResultSet resultSet = statement.executeQuery()) {
                if (resultSet.next()) {
                    return Optional.of(mapRow(resultSet));
                }

                return Optional.empty();
            }

        } catch (SQLException exception) {
            throw new RuntimeException(
                    "Failed to find task execution: " + id,
                    exception
            );
        }
    }

    /**
     * Finds and locks a task execution using a caller-managed transaction.
     *
     * The row remains locked until the caller commits or rolls back.
     * This method does not close the connection.
     */
    @Override
    public Optional<TaskExecutionData> findByIdForUpdate(
            Connection connection,
            UUID taskExecutionId
    ) throws SQLException {

        Objects.requireNonNull(connection, "Connection cannot be null");

        try (PreparedStatement statement =
                     connection.prepareStatement(FIND_BY_ID_FOR_UPDATE_SQL)) {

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
    public List<TaskExecutionData> findByWorkflowExecutionId(
            UUID workflowExecutionId
    ) {

        List<TaskExecutionData> tasks = new ArrayList<>();

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(FIND_BY_WORKFLOW_ID_SQL)) {

            statement.setObject(1, workflowExecutionId);

            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    tasks.add(mapRow(resultSet));
                }
            }

            return tasks;

        } catch (SQLException exception) {
            throw new RuntimeException(
                    "Failed to find tasks for workflow execution: "
                            + workflowExecutionId,
                    exception
            );
        }
    }

    @Override
    public boolean update(
            TaskExecutionData taskExecution,
            long expectedVersion
    ) {

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(UPDATE_SQL)) {

            bindUpdateParameters(statement, taskExecution, expectedVersion);

            return statement.executeUpdate() == 1;

        } catch (SQLException exception) {
            throw new RuntimeException(
                    "Failed to update task execution: "
                            + taskExecution.id(),
                    exception
            );
        }
    }

    /**
     * Updates a task execution using a caller-managed transaction.
     *
     * Does not commit, rollback, or close the connection.
     */
    public boolean update(
            Connection connection,
            TaskExecutionData taskExecution,
            long expectedVersion
    ) throws SQLException {

        Objects.requireNonNull(connection, "Connection cannot be null");
        Objects.requireNonNull(
                taskExecution,
                "Task execution cannot be null"
        );

        try (PreparedStatement statement =
                     connection.prepareStatement(UPDATE_SQL)) {

            bindUpdateParameters(statement, taskExecution, expectedVersion);

            return statement.executeUpdate() == 1;
        }
    }

    private void bindUpdateParameters(
            PreparedStatement statement,
            TaskExecutionData taskExecution,
            long expectedVersion
    ) throws SQLException {

        statement.setString(1, taskExecution.status());

        setInstant(statement, 2, taskExecution.startedAt());
        setInstant(statement, 3, taskExecution.completedAt());
        setNullableLong(statement, 4, taskExecution.durationMillis());

        statement.setString(
                5,
                normalizeJson(taskExecution.outputJson())
        );

        statement.setString(6, taskExecution.failureMessage());
        setInstant(statement, 7, taskExecution.nextRetryAt());

        statement.setObject(8, taskExecution.id());
        statement.setLong(9, expectedVersion);
    }

    private TaskExecutionData mapRow(ResultSet resultSet)
            throws SQLException {

        return new TaskExecutionData(
                resultSet.getObject("id", UUID.class),
                resultSet.getObject("workflow_execution_id", UUID.class),
                resultSet.getString("task_id"),
                resultSet.getString("status"),
                getInstant(resultSet, "started_at"),
                getInstant(resultSet, "completed_at"),
                getNullableLong(resultSet, "duration_ms"),
                resultSet.getString("output_json"),
                resultSet.getString("failure_message"),
                resultSet.getLong("version"),
                getInstant(resultSet, "next_retry_at")
        );
    }

    private static String normalizeJson(String json) {
        return json == null ? "null" : json;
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
