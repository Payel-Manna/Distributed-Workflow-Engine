
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.WorkflowExecutionRepository;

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
            deadline_at,
            max_observed_concurrency,
            version,
            idempotency_key,
            request_hash,
            traceparent,
            tracestate
        )
        VALUES (?, ?, ?, CAST(? AS jsonb), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

    private static final String INSERT_IF_ABSENT_SQL = INSERT_SQL.replace(
        "VALUES (?, ?, ?, CAST(? AS jsonb), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        """
        VALUES (?, ?, ?, CAST(? AS jsonb), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (idempotency_key) DO NOTHING
        """
);

    private static final String FIND_BY_ID_SQL = """
        SELECT
            id,
            workflow_id,
            status,
            definition_json,
            created_at,
            started_at,
            completed_at,
            deadline_at,
            max_observed_concurrency,
            version,
            idempotency_key,
            request_hash,
            traceparent,
            tracestate
        FROM workflow_executions
        WHERE id = ?
        """;

    private static final String FIND_BY_ID_FOR_UPDATE_SQL = """
            SELECT
                id,
                workflow_id,
                status,
                definition_json,
                created_at,
                deadline_at,
                started_at,
                completed_at,
                max_observed_concurrency,
                version,
                idempotency_key,
                request_hash,
                traceparent,
                tracestate
            FROM workflow_executions
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String FIND_BY_IDEMPOTENCY_KEY_SQL = """
            SELECT
                id,
                workflow_id,
                status,
                definition_json,
                created_at,
                deadline_at,
                started_at,
                completed_at,
                max_observed_concurrency,
                version,
                idempotency_key,
                request_hash,
                traceparent,
                tracestate
            FROM workflow_executions
            WHERE idempotency_key = ?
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

    private static final String FIND_EXPIRED_ACTIVE_WORKFLOWS_SQL = """
        SELECT
            id,
            workflow_id,
            status,
            definition_json,
            created_at,
            started_at,
            completed_at,
            deadline_at,
            max_observed_concurrency,
            version,
            idempotency_key,
            request_hash,
            traceparent,
            tracestate
        FROM workflow_executions
        WHERE deadline_at IS NOT NULL
          AND deadline_at <= ?
          AND status IN ('CREATED', 'RUNNING', 'PAUSING', 'PAUSED')
        ORDER BY deadline_at ASC
        LIMIT ?
        """;

        private static final String FIND_NEXT_SCHEDULABLE_WORKFLOW_SQL = """
    SELECT
        workflow.id,
        workflow.workflow_id,
        workflow.status,
        workflow.definition_json,
        workflow.created_at,
        workflow.deadline_at,
        workflow.started_at,
        workflow.completed_at,
        workflow.max_observed_concurrency,
        workflow.version,
        workflow.idempotency_key,
        workflow.request_hash,
        workflow.traceparent,
        workflow.tracestate
    FROM workflow_executions workflow
    WHERE workflow.status IN ('CREATED', 'RUNNING')
      AND (
          workflow.deadline_at IS NULL
          OR workflow.deadline_at > ?
      )
      AND EXISTS (
          SELECT 1
          FROM task_executions task
          WHERE task.workflow_execution_id = workflow.id
            AND task.status = 'READY'
            AND (
                task.next_retry_at IS NULL
                OR task.next_retry_at <= ?
            )
      )
    ORDER BY
        workflow.last_scheduled_at ASC NULLS FIRST,
        workflow.created_at ASC,
        workflow.id ASC
    LIMIT 1
    """;

private static final String MARK_SCHEDULED_SQL = """
    UPDATE workflow_executions
    SET last_scheduled_at = ?
    WHERE id = ?
    """;


    private final DatabaseConnectionFactory connectionFactory;

    public PostgresWorkflowExecutionRepository(
            DatabaseConnectionFactory connectionFactory
    ) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
    }

    @Override
public Optional<WorkflowExecutionData> findNextSchedulableWorkflow(
        Connection connection,
        Instant now
) throws SQLException {

    Objects.requireNonNull(connection);
    Objects.requireNonNull(now);

    try (PreparedStatement statement =
                 connection.prepareStatement(
                         FIND_NEXT_SCHEDULABLE_WORKFLOW_SQL
                 )) {

        setTimestamp(statement, 1, now);
        setTimestamp(statement, 2, now);

        try (ResultSet resultSet = statement.executeQuery()) {
            if (!resultSet.next()) {
                return Optional.empty();
            }

            return Optional.of(mapRow(resultSet));
        }
    }
}

@Override
public void markScheduled(
        Connection connection,
        UUID workflowExecutionId,
        Instant scheduledAt
) throws SQLException {

    Objects.requireNonNull(connection);
    Objects.requireNonNull(workflowExecutionId);
    Objects.requireNonNull(scheduledAt);

    try (PreparedStatement statement =
                 connection.prepareStatement(MARK_SCHEDULED_SQL)) {

        setTimestamp(statement, 1, scheduledAt);
        statement.setObject(2, workflowExecutionId);

        if (statement.executeUpdate() != 1) {
            throw new SQLException(
                    "Failed to update workflow scheduling timestamp: "
                            + workflowExecutionId
            );
        }
    }
}

    
    @Override
public List<WorkflowExecutionData> findExpiredActiveWorkflows(
        Instant now,
        int limit
) throws SQLException {

    Objects.requireNonNull(now);

    if (limit <= 0) {
        throw new IllegalArgumentException(
                "Limit must be greater than zero"
        );
    }

    List<WorkflowExecutionData> workflows = new ArrayList<>();

    try (Connection connection = connectionFactory.getConnection();
         PreparedStatement statement =
                 connection.prepareStatement(
                         FIND_EXPIRED_ACTIVE_WORKFLOWS_SQL
                 )) {

        setTimestamp(statement, 1, now);
        statement.setInt(2, limit);

        try (ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                workflows.add(mapRow(resultSet));
            }
        }
    }

    return workflows;
}

    @Override
    public boolean insertIfAbsent(
            Connection connection,
            WorkflowExecutionData execution
    ) throws SQLException {

        Objects.requireNonNull(connection);
        Objects.requireNonNull(execution);

        if (execution.idempotencyKey() == null) {
            throw new IllegalArgumentException(
                    "Idempotency key is required for insertIfAbsent"
            );
        }

        try (PreparedStatement statement =
                     connection.prepareStatement(INSERT_IF_ABSENT_SQL)) {

            bindInsertParameters(statement, execution);

            return statement.executeUpdate() == 1;
        }
    }

    @Override
    public Optional<WorkflowExecutionData> findByIdempotencyKey(
            Connection connection,
            String idempotencyKey
    ) throws SQLException {

        Objects.requireNonNull(connection);
        Objects.requireNonNull(idempotencyKey);

        try (PreparedStatement statement =
                     connection.prepareStatement(
                             FIND_BY_IDEMPOTENCY_KEY_SQL
                     )) {

            statement.setString(1, idempotencyKey);

            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return Optional.empty();
                }

                return Optional.of(mapRow(resultSet));
            }
        }
    }

    @Override
    public void save(WorkflowExecutionData execution) throws SQLException {
        Objects.requireNonNull(execution);

        try (Connection connection = connectionFactory.getConnection()) {
            save(connection, execution);
        }
    }

    public void save(
            Connection connection,
            WorkflowExecutionData execution
    ) throws SQLException {

        Objects.requireNonNull(connection);
        Objects.requireNonNull(execution);

        try (PreparedStatement statement =
                     connection.prepareStatement(INSERT_SQL)) {

            bindInsertParameters(statement, execution);
            statement.executeUpdate();
        }
    }

    private static void bindInsertParameters(
            PreparedStatement statement,
            WorkflowExecutionData execution
    ) throws SQLException {

        statement.setObject(1, execution.id());
        statement.setString(2, execution.workflowId());
        statement.setString(3, execution.status());
        statement.setString(4, execution.definitionJson());

        setTimestamp(statement, 5, execution.createdAt());
setTimestamp(statement, 6, execution.startedAt());
setTimestamp(statement, 7, execution.completedAt());
setTimestamp(statement, 8, execution.deadlineAt());

statement.setInt(9, execution.maxObservedConcurrency());
statement.setLong(10, execution.version());

statement.setString(11, execution.idempotencyKey());
statement.setString(12, execution.requestHash());
statement.setString(13, execution.traceparent());
statement.setString(14, execution.tracestate());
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

            statement.setInt(4, execution.maxObservedConcurrency());
            statement.setObject(5, execution.id());
            statement.setLong(6, expectedVersion);

            return statement.executeUpdate() == 1;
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

            statement.setInt(4, execution.maxObservedConcurrency());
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
            getInstant(resultSet, "deadline_at"), // NEW
            resultSet.getInt("max_observed_concurrency"),
            resultSet.getLong("version"),
            resultSet.getString("idempotency_key"),
            resultSet.getString("request_hash"),
            resultSet.getString("traceparent"),
            resultSet.getString("tracestate")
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
