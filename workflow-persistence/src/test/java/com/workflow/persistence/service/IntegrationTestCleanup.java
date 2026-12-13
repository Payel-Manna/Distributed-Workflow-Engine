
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
                // Workflow deletion cascades to tasks, attempts,
                // dependencies, and worker leases.
                try (PreparedStatement statement =
                             connection.prepareStatement(
                                     "DELETE FROM workflow_executions WHERE id = ?"
                             )) {

                    for (UUID id : workflowExecutionIds) {
                        statement.setObject(1, id);
                        statement.addBatch();
                    }

                    statement.executeBatch();
                }

                // Delete workers only after their leases are removed.
                try (PreparedStatement statement =
                             connection.prepareStatement(
                                     "DELETE FROM workers WHERE id = ?"
                             )) {

                    for (UUID id : workerIds) {
                        statement.setObject(1, id);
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
