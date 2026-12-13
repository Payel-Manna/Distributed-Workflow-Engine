
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

import java.util.Objects;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

public final class PostgresWorkflowExecutionRepository
        implements WorkflowExecutionRepository {

    private static final String INSERT_SQL = """
            INSERT INTO workflow_executions (
                id,
                workflow_id,
                status,
                definition_json,
                created_at,
                started_at,
                completed_at,
                max_observed_concurrency,
                version
            )
            VALUES (?, ?, ?, CAST(? AS jsonb), ?, ?, ?, ?, ?)
            """;

    private static final String FIND_BY_ID_SQL = """
            SELECT
                id,
                workflow_id,
                status,
                definition_json,
                created_at,
                started_at,
                completed_at,
                max_observed_concurrency,
                version
            FROM workflow_executions
            WHERE id = ?
            """;

    private static final String UPDATE_SQL = """
            UPDATE workflow_executions
            SET
                status = ?,
                started_at = ?,
                completed_at = ?,
                max_observed_concurrency = ?,
                version = version + 1
            WHERE id = ?
              AND version = ?
            """;


private static final String FIND_BY_ID_FOR_UPDATE_SQL = """
        SELECT
            id,
            workflow_id,
            status,
            definition_json,
            created_at,
            started_at,
            completed_at,
            max_observed_concurrency,
            version
        FROM workflow_executions
        WHERE id = ?
        FOR UPDATE
        """;


    private final DatabaseConnectionFactory connectionFactory;

    public PostgresWorkflowExecutionRepository(
            DatabaseConnectionFactory connectionFactory
    ) {
        this.connectionFactory = connectionFactory;
    }


@Override
public Optional<WorkflowExecutionData> findByIdForUpdate(
        Connection connection,
        UUID executionId
) throws SQLException {

    Objects.requireNonNull(connection);
    Objects.requireNonNull(executionId);

    try (PreparedStatement statement =
                 connection.prepareStatement(
                         FIND_BY_ID_FOR_UPDATE_SQL
                 )) {

        statement.setObject(1, executionId);

        try (ResultSet resultSet = statement.executeQuery()) {
            if (!resultSet.next()) {
                return Optional.empty();
            }

            return Optional.of(mapRow(resultSet));
        }
    }
}

@Override
public boolean update(
        Connection connection,
        WorkflowExecutionData execution,
        long expectedVersion
) throws SQLException {

    Objects.requireNonNull(connection);
    Objects.requireNonNull(execution);

    try (PreparedStatement statement =
                 connection.prepareStatement(UPDATE_SQL)) {

        statement.setString(1, execution.status());

        setTimestamp(statement, 2, execution.startedAt());
        setTimestamp(statement, 3, execution.completedAt());

        statement.setInt(
                4,
                execution.maxObservedConcurrency()
        );

        statement.setObject(5, execution.id());
        statement.setLong(6, expectedVersion);

        return statement.executeUpdate() == 1;
    }
}


    @Override
public void save(WorkflowExecutionData execution) throws SQLException {
    Objects.requireNonNull(execution, "Execution cannot be null");

    try (Connection connection = connectionFactory.getConnection()) {
        save(connection, execution);
    }
}

/**
 * Saves a workflow execution using a caller-managed connection.
 *
 * This method does not commit, rollback, or close the connection.
 * The caller owns the transaction lifecycle.
 */
public void save(
        Connection connection,
        WorkflowExecutionData execution
) throws SQLException {

    Objects.requireNonNull(connection, "Connection cannot be null");
    Objects.requireNonNull(execution, "Execution cannot be null");

    try (PreparedStatement statement =
                 connection.prepareStatement(INSERT_SQL)) {

        statement.setObject(1, execution.id());
        statement.setString(2, execution.workflowId());
        statement.setString(3, execution.status());
        statement.setString(4, execution.definitionJson());

        setTimestamp(statement, 5, execution.createdAt());
        setTimestamp(statement, 6, execution.startedAt());
        setTimestamp(statement, 7, execution.completedAt());

        statement.setInt(8, execution.maxObservedConcurrency());
        statement.setLong(9, execution.version());

        statement.executeUpdate();
    }
}

    @Override
    public Optional<WorkflowExecutionData> findById(
            UUID executionId
    ) throws SQLException {

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(FIND_BY_ID_SQL)) {

            statement.setObject(1, executionId);

            try (ResultSet resultSet = statement.executeQuery()) {

                if (!resultSet.next()) {
                    return Optional.empty();
                }

                return Optional.of(mapRow(resultSet));
            }
        }
    }

    @Override
    public boolean update(
            WorkflowExecutionData execution,
            long expectedVersion
    ) throws SQLException {

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(UPDATE_SQL)) {

            statement.setString(1, execution.status());

            setTimestamp(statement, 2, execution.startedAt());
            setTimestamp(statement, 3, execution.completedAt());

            statement.setInt(
                    4,
                    execution.maxObservedConcurrency()
            );

            statement.setObject(5, execution.id());
            statement.setLong(6, expectedVersion);

            return statement.executeUpdate() == 1;
        }
    }

    private static WorkflowExecutionData mapRow(
            ResultSet resultSet
    ) throws SQLException {

        return new WorkflowExecutionData(
                resultSet.getObject("id", UUID.class),
                resultSet.getString("workflow_id"),
                resultSet.getString("status"),
                resultSet.getString("definition_json"),
                getInstant(resultSet, "created_at"),
                getInstant(resultSet, "started_at"),
                getInstant(resultSet, "completed_at"),
                resultSet.getInt("max_observed_concurrency"),
                resultSet.getLong("version")
        );
    }

    private static void setTimestamp(
            PreparedStatement statement,
            int index,
            Instant instant
    ) throws SQLException {

        if (instant == null) {
            statement.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE);
            return;
        }

        statement.setObject(
                index,
                instant.atOffset(ZoneOffset.UTC)
        );
    }

    private static Instant getInstant(
            ResultSet resultSet,
            String column
    ) throws SQLException {

        OffsetDateTime value =
                resultSet.getObject(column, OffsetDateTime.class);

        return value == null ? null : value.toInstant();
    }
}
