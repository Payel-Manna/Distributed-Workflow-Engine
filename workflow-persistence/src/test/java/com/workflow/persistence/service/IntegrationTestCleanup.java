
package com.workflow.persistence.service;

import com.workflow.persistence.connection.DatabaseConnectionFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Set;
import java.util.UUID;

final class IntegrationTestCleanup {

    private IntegrationTestCleanup() {
    }

    static void deleteFixtures(
            DatabaseConnectionFactory connectionFactory,
            Set<UUID> workflowExecutionIds,
            Set<UUID> workerIds
    ) throws SQLException {

        try (Connection connection = connectionFactory.getConnection()) {
            connection.setAutoCommit(false);

            try {
                // 1. Delete leases belonging to test workflows.
                try (PreparedStatement statement =
                             connection.prepareStatement("""
                                 DELETE FROM worker_leases
                                 WHERE task_execution_id IN (
                                     SELECT id
                                     FROM task_executions
                                     WHERE workflow_execution_id = ?
                                 )
                                 """)) {

                    for (UUID workflowId : workflowExecutionIds) {
                        statement.setObject(1, workflowId);
                        statement.addBatch();
                    }

                    statement.executeBatch();
                }

                // 2. Delete any remaining leases belonging to test workers.
                try (PreparedStatement statement =
                             connection.prepareStatement("""
                                 DELETE FROM worker_leases
                                 WHERE worker_id = ?
                                 """)) {

                    for (UUID workerId : workerIds) {
                        statement.setObject(1, workerId);
                        statement.addBatch();
                    }

                    statement.executeBatch();
                }

                // 3. Delete workflows and their dependent records.
                try (PreparedStatement statement =
                             connection.prepareStatement("""
                                 DELETE FROM workflow_executions
                                 WHERE id = ?
                                 """)) {

                    for (UUID workflowId : workflowExecutionIds) {
                        statement.setObject(1, workflowId);
                        statement.addBatch();
                    }

                    statement.executeBatch();
                }

                // 4. Workers can now safely be deleted.
                try (PreparedStatement statement =
                             connection.prepareStatement("""
                                 DELETE FROM workers
                                 WHERE id = ?
                                 """)) {

                    for (UUID workerId : workerIds) {
                        statement.setObject(1, workerId);
                        statement.addBatch();
                    }

                    statement.executeBatch();
                }

                connection.commit();

            } catch (SQLException | RuntimeException exception) {
                connection.rollback();
                throw exception;
            }
        }
    }
}
