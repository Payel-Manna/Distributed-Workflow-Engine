
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.WorkerLeaseData;
import com.workflow.persistence.repository.WorkerLeaseRepository;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public class PostgresWorkerLeaseRepository
        implements WorkerLeaseRepository {

    private static final String INSERT_SQL = """
            INSERT INTO worker_leases (
                id,
                task_execution_id,
                worker_id,
                lease_token,
                status,
                acquired_at,
                last_renewed_at,
                expires_at,
                version
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String FIND_BY_ID_SQL = """
            SELECT *
            FROM worker_leases
            WHERE id = ?
            """;
    
    private static final String FIND_BY_ID_FOR_UPDATE_SQL = """
        SELECT *
        FROM worker_leases
        WHERE id = ?
        FOR UPDATE
        """;

    private static final String FIND_ACTIVE_BY_TASK_SQL = """
        SELECT *
        FROM worker_leases
        WHERE task_execution_id = ?
          AND status = 'ACTIVE'
        FOR UPDATE
        """;

    private static final String FIND_EXPIRED_ACTIVE_SQL = """
            SELECT *
            FROM worker_leases
            WHERE status = 'ACTIVE'
              AND expires_at <= ?
            ORDER BY expires_at
            """;

    private static final String UPDATE_SQL = """
            UPDATE worker_leases
            SET status = ?,
                last_renewed_at = ?,
                expires_at = ?,
                version = version + 1
            WHERE id = ?
              AND version = ?
              AND status = 'ACTIVE'
            """;

    private final DatabaseConnectionFactory connectionFactory;

    public PostgresWorkerLeaseRepository(
            DatabaseConnectionFactory connectionFactory
    ) {
        this.connectionFactory = connectionFactory;
    }

    
@Override
public void save(WorkerLeaseData lease) throws SQLException {
    try (Connection connection = connectionFactory.getConnection()) {
        save(connection, lease);
    }
}

/**
 * Saves a lease using a caller-managed transaction.
 *
 * Does not commit, rollback, or close the connection.
 */
@Override
public void save(
        Connection connection,
        WorkerLeaseData lease
) throws SQLException {

    try (PreparedStatement statement =
                 connection.prepareStatement(INSERT_SQL)) {

        statement.setObject(1, lease.id());
        statement.setObject(2, lease.taskExecutionId());
        statement.setObject(3, lease.workerId());
        statement.setObject(4, lease.leaseToken());
        statement.setString(5, lease.status());
        statement.setObject(6, toOffsetDateTime(lease.acquiredAt()));
        statement.setObject(7, toOffsetDateTime(lease.lastRenewedAt()));
        statement.setObject(8, toOffsetDateTime(lease.expiresAt()));
        statement.setLong(9, lease.version());

        statement.executeUpdate();
    }
}


    @Override
    public Optional<WorkerLeaseData> findById(UUID leaseId)
            throws SQLException {

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(FIND_BY_ID_SQL)) {

            statement.setObject(1, leaseId);

            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return Optional.empty();
                }

                return Optional.of(mapRow(resultSet));
            }
        }
    }
       
       /**
 * Finds and locks a lease row using a caller-managed transaction.
 *
 * The row remains locked until the caller commits or rolls back.
 * This method does not close the connection.
 */
public Optional<WorkerLeaseData> findByIdForUpdate(
        Connection connection,
        UUID leaseId
) throws SQLException {

    try (PreparedStatement statement =
                 connection.prepareStatement(FIND_BY_ID_FOR_UPDATE_SQL)) {

        statement.setObject(1, leaseId);

        try (ResultSet resultSet = statement.executeQuery()) {
            if (!resultSet.next()) {
                return Optional.empty();
            }

            return Optional.of(mapRow(resultSet));
        }
    }
}
    
@Override
public Optional<WorkerLeaseData> findActiveByTaskExecutionId(
        UUID taskExecutionId
) throws SQLException {

    try (Connection connection = connectionFactory.getConnection()) {
        return findActiveByTaskExecutionId(connection, taskExecutionId);
    }
}

/**
 * Finds an active lease using a caller-managed transaction.
 *
 * Does not commit, rollback, or close the connection.
 */
@Override
public Optional<WorkerLeaseData> findActiveByTaskExecutionId(
        Connection connection,
        UUID taskExecutionId
) throws SQLException {

    try (PreparedStatement statement =
                 connection.prepareStatement(FIND_ACTIVE_BY_TASK_SQL)) {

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
    public List<WorkerLeaseData> findExpiredActive(Instant now)
            throws SQLException {

        List<WorkerLeaseData> leases = new ArrayList<>();

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(FIND_EXPIRED_ACTIVE_SQL)) {

            statement.setObject(1, toOffsetDateTime(now));

            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    leases.add(mapRow(resultSet));
                }
            }
        }

        return List.copyOf(leases);
    }

    @Override
    public boolean update(
            WorkerLeaseData lease,
            long expectedVersion
    ) throws SQLException {

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(UPDATE_SQL)) {

            statement.setString(1, lease.status());
            statement.setObject(2, toOffsetDateTime(lease.lastRenewedAt()));
            statement.setObject(3, toOffsetDateTime(lease.expiresAt()));
            statement.setObject(4, lease.id());
            statement.setLong(5, expectedVersion);

            return statement.executeUpdate() == 1;
        }
    }
    
    /**
 * Updates a lease using a caller-managed transaction.
 *
 * Does not commit, rollback, or close the connection.
 */
public boolean update(
        Connection connection,
        WorkerLeaseData lease,
        long expectedVersion
) throws SQLException {

    try (PreparedStatement statement =
                 connection.prepareStatement(UPDATE_SQL)) {

        statement.setString(1, lease.status());
        statement.setObject(2, toOffsetDateTime(lease.lastRenewedAt()));
        statement.setObject(3, toOffsetDateTime(lease.expiresAt()));
        statement.setObject(4, lease.id());
        statement.setLong(5, expectedVersion);

        return statement.executeUpdate() == 1;
    }
}

    private static WorkerLeaseData mapRow(ResultSet resultSet)
            throws SQLException {

        return new WorkerLeaseData(
                resultSet.getObject("id", UUID.class),
                resultSet.getObject("task_execution_id", UUID.class),
                resultSet.getObject("worker_id", UUID.class),
                resultSet.getObject("lease_token", UUID.class),
                resultSet.getString("status"),
                toInstant(resultSet.getObject(
                        "acquired_at", OffsetDateTime.class)),
                toInstant(resultSet.getObject(
                        "last_renewed_at", OffsetDateTime.class)),
                toInstant(resultSet.getObject(
                        "expires_at", OffsetDateTime.class)),
                resultSet.getLong("version")
        );
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }

    private static Instant toInstant(OffsetDateTime timestamp) {
        return timestamp.toInstant();
    }
}
