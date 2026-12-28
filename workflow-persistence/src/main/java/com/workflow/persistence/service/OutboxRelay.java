package com.workflow.persistence.service;

import com.workflow.messaging.TaskReadyEvent;
import com.workflow.messaging.TaskReadyPublisher;
import com.workflow.persistence.connection.DatabaseConnectionFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Moves outbox rows to the broker. Delivery is at-least-once: a crash between
 * the broker confirm and the commit republishes the batch. SKIP LOCKED lets
 * several relays run without publishing the same row concurrently.
 */
public final class OutboxRelay implements AutoCloseable {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(OutboxRelay.class);

    private static final String LOCK_BATCH_SQL = """
            SELECT o.id, o.task_execution_id, t.workflow_execution_id,
                   w.traceparent, w.tracestate
            FROM task_outbox o
            JOIN task_executions t ON t.id = o.task_execution_id
            JOIN workflow_executions w ON w.id = t.workflow_execution_id
            WHERE o.published_at IS NULL AND o.available_at <= now()
            ORDER BY o.available_at, o.created_at
            LIMIT ?
            FOR UPDATE OF o SKIP LOCKED
            """;

    private static final String MARK_PUBLISHED_SQL =
            "UPDATE task_outbox SET published_at = now() WHERE id = ?";

    private static final String PURGE_SQL = """
            DELETE FROM task_outbox
            WHERE published_at < now() - INTERVAL '1 day'
            """;

    private final DatabaseConnectionFactory connectionFactory;
    private final TaskReadyPublisher publisher;
    private final int batchSize;
    private ScheduledExecutorService scheduler;

    public OutboxRelay(
            DatabaseConnectionFactory connectionFactory,
            TaskReadyPublisher publisher,
            int batchSize
    ) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
        this.publisher = Objects.requireNonNull(publisher);
        if (batchSize <= 0) {
            throw new IllegalArgumentException("Batch size must be positive");
        }
        this.batchSize = batchSize;
    }

    /** Publishes one batch and returns how many events were sent. */
    public int relayOnce() throws Exception {
        try (Connection connection = connectionFactory.getConnection()) {
            connection.setAutoCommit(false);
            try {
                List<TaskReadyEvent> events = lockBatch(connection);

                if (!events.isEmpty()) {
                    publisher.publish(events);
                    markPublished(connection, events);
                }

                connection.commit();
                return events.size();

            } catch (Exception exception) {
                connection.rollback();
                throw exception;
            }
        }
    }

    public synchronized void start(long intervalMillis) {
        if (scheduler != null) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "outbox-relay");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleWithFixedDelay(
                this::drainSafely, 0, intervalMillis, TimeUnit.MILLISECONDS);
        scheduler.scheduleWithFixedDelay(
                this::purgeSafely, 1, 60, TimeUnit.MINUTES);
    }

    private void drainSafely() {
        try {
            while (relayOnce() == batchSize) {
                // Keep going while there is a backlog.
            }
        } catch (Exception exception) {
            LOGGER.warn("Outbox publish failed, will retry: {}",
                    exception.toString());
        }
    }

    private void purgeSafely() {
        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(PURGE_SQL)) {
            statement.executeUpdate();
        } catch (SQLException exception) {
            LOGGER.warn("Outbox purge failed", exception);
        }
    }

    private List<TaskReadyEvent> lockBatch(Connection connection)
            throws SQLException {
        try (PreparedStatement statement =
                     connection.prepareStatement(LOCK_BATCH_SQL)) {
            statement.setInt(1, batchSize);
            try (ResultSet rows = statement.executeQuery()) {
                List<TaskReadyEvent> events = new ArrayList<>();
                while (rows.next()) {
                    events.add(new TaskReadyEvent(
                            rows.getObject(1, UUID.class),
                            rows.getObject(2, UUID.class),
                            rows.getObject(3, UUID.class),
                            rows.getString(4),
                            rows.getString(5)));
                }
                return events;
            }
        }
    }

    private void markPublished(
            Connection connection,
            List<TaskReadyEvent> events
    ) throws SQLException {
        try (PreparedStatement statement =
                     connection.prepareStatement(MARK_PUBLISHED_SQL)) {
            for (TaskReadyEvent event : events) {
                statement.setObject(1, event.eventId());
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    @Override
    public synchronized void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }
}
