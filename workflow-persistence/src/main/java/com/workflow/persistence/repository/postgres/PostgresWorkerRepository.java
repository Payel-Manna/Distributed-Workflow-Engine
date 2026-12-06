
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.WorkerData;
import com.workflow.persistence.repository.WorkerRepository;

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

public class PostgresWorkerRepository implements WorkerRepository {

    private final DatabaseConnectionFactory connectionFactory;

    private static final String INSERT_SQL = """
            INSERT INTO workers (
                id,
                worker_name,
                hostname,
                status,
                registered_at,
                last_heartbeat_at,
                version
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String FIND_BY_ID_SQL = """
            SELECT
                id,
                worker_name,
                hostname,
                status,
                registered_at,
                last_heartbeat_at,
                version
            FROM workers
            WHERE id = ?
            """;
            
    private static final String FIND_BY_ID_FOR_UPDATE_SQL = """
        SELECT
            id,
            worker_name,
            hostname,
            status,
            registered_at,
            last_heartbeat_at,
            version
        FROM workers
        WHERE id = ?
        FOR UPDATE
        """;

    private static final String FIND_ALL_ACTIVE_SQL = """
            SELECT
                id,
                worker_name,
                hostname,
                status,
                registered_at,
                last_heartbeat_at,
                version
            FROM workers
            WHERE status = 'ACTIVE'
            ORDER BY registered_at
            """;

    private static final String UPDATE_SQL = """
            UPDATE workers
            SET
                worker_name = ?,
                hostname = ?,
                status = ?,
                last_heartbeat_at = ?,
                version = version + 1
            WHERE id = ?
              AND version = ?
            """;

    public PostgresWorkerRepository(
            DatabaseConnectionFactory connectionFactory
    ) {
        this.connectionFactory = Objects.requireNonNull(
                connectionFactory,
                "Connection factory cannot be null"
        );
    }

    @Override
    public void save(WorkerData worker) throws SQLException {
        Objects.requireNonNull(worker, "Worker cannot be null");

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(INSERT_SQL)) {

            statement.setObject(1, worker.id());
            statement.setString(2, worker.workerName());
            statement.setString(3, worker.hostname());
            statement.setString(4, worker.status());

            setInstant(statement, 5, worker.registeredAt());
            setInstant(statement, 6, worker.lastHeartbeatAt());

            statement.setLong(7, worker.version());

            statement.executeUpdate();
        }
    }

    @Override
    public Optional<WorkerData> findById(UUID workerId)
            throws SQLException {

        Objects.requireNonNull(workerId, "Worker ID cannot be null");

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(FIND_BY_ID_SQL)) {

            statement.setObject(1, workerId);

            try (ResultSet resultSet = statement.executeQuery()) {
                if (resultSet.next()) {
                    return Optional.of(mapRow(resultSet));
                }

                return Optional.empty();
            }
        }
    }

    @Override
    public List<WorkerData> findAllActive() throws SQLException {

        List<WorkerData> workers = new ArrayList<>();

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(FIND_ALL_ACTIVE_SQL);
             ResultSet resultSet = statement.executeQuery()) {

            while (resultSet.next()) {
                workers.add(mapRow(resultSet));
            }
        }

        return workers;
    }

    @Override
    public boolean update(
            WorkerData worker,
            long expectedVersion
    ) throws SQLException {

        Objects.requireNonNull(worker, "Worker cannot be null");

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(UPDATE_SQL)) {

            statement.setString(1, worker.workerName());
            statement.setString(2, worker.hostname());
            statement.setString(3, worker.status());
            setInstant(statement, 4, worker.lastHeartbeatAt());

            statement.setObject(5, worker.id());
            statement.setLong(6, expectedVersion);

            return statement.executeUpdate() == 1;
        }
    }

    private static WorkerData mapRow(ResultSet resultSet)
            throws SQLException {

        return new WorkerData(
                resultSet.getObject("id", UUID.class),
                resultSet.getString("worker_name"),
                resultSet.getString("hostname"),
                resultSet.getString("status"),
                getInstant(resultSet, "registered_at"),
                getInstant(resultSet, "last_heartbeat_at"),
                resultSet.getLong("version")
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

    @Override
public Optional<WorkerData> findByIdForUpdate(
        Connection connection,
        UUID workerId
) throws SQLException {

    Objects.requireNonNull(connection, "Connection cannot be null");
    Objects.requireNonNull(workerId, "Worker ID cannot be null");

    try (PreparedStatement statement =
                 connection.prepareStatement(FIND_BY_ID_FOR_UPDATE_SQL)) {

        statement.setObject(1, workerId);

        try (ResultSet resultSet = statement.executeQuery()) {
            if (resultSet.next()) {
                return Optional.of(mapRow(resultSet));
            }

            return Optional.empty();
        }
    }
}

}
