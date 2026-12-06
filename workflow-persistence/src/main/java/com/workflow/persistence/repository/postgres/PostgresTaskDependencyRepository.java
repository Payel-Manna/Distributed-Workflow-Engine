
package com.workflow.persistence.repository.postgres;

import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskDependencyData;
import com.workflow.persistence.repository.TaskDependencyRepository;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class PostgresTaskDependencyRepository
        implements TaskDependencyRepository {

    private final DatabaseConnectionFactory connectionFactory;

    public PostgresTaskDependencyRepository(
            DatabaseConnectionFactory connectionFactory
    ) {
        this.connectionFactory = connectionFactory;
    }

    private static final String INSERT_SQL = """
            INSERT INTO task_dependencies (
                workflow_execution_id,
                task_id,
                depends_on_task_id
            )
            VALUES (?, ?, ?)
            """;

    private static final String FIND_BY_WORKFLOW_ID_SQL = """
            SELECT
                workflow_execution_id,
                task_id,
                depends_on_task_id
            FROM task_dependencies
            WHERE workflow_execution_id = ?
            ORDER BY task_id, depends_on_task_id
            """;

    
    @Override
public void saveAll(
        UUID workflowExecutionId,
        List<TaskDependencyData> dependencies
) throws SQLException {

    try (Connection connection = connectionFactory.getConnection()) {
        boolean previousAutoCommit = connection.getAutoCommit();
        connection.setAutoCommit(false);

        try {
            saveAll(connection, workflowExecutionId, dependencies);
            connection.commit();

        } catch (SQLException | RuntimeException exception) {
            connection.rollback();
            throw exception;

        } finally {
            connection.setAutoCommit(previousAutoCommit);
        }
    }
}

/**
 * Saves dependencies using a caller-managed connection.
 *
 * Does not commit, rollback, or close the connection.
 */
public void saveAll(
        Connection connection,
        UUID workflowExecutionId,
        List<TaskDependencyData> dependencies
) throws SQLException {

    if (connection == null) {
        throw new IllegalArgumentException("Connection cannot be null");
    }

    if (workflowExecutionId == null) {
        throw new IllegalArgumentException(
                "Workflow execution ID cannot be null"
        );
    }

    if (dependencies == null) {
        throw new IllegalArgumentException(
                "Dependencies list cannot be null"
        );
    }

    if (dependencies.isEmpty()) {
        return;
    }

    try (PreparedStatement statement =
                 connection.prepareStatement(INSERT_SQL)) {

        for (TaskDependencyData dependency : dependencies) {

            if (dependency == null) {
                throw new IllegalArgumentException(
                        "Dependency cannot be null"
                );
            }

            if (!workflowExecutionId.equals(
                    dependency.workflowExecutionId()
            )) {
                throw new IllegalArgumentException(
                        "All dependencies must belong to the "
                                + "provided workflow execution"
                );
            }

            statement.setObject(1, dependency.workflowExecutionId());
            statement.setString(2, dependency.taskId());
            statement.setString(3, dependency.dependsOnTaskId());

            statement.addBatch();
        }

        statement.executeBatch();
    }
}

    @Override
    public List<TaskDependencyData> findByWorkflowExecutionId(
            UUID workflowExecutionId
    ) throws SQLException {

        if (workflowExecutionId == null) {
            throw new IllegalArgumentException(
                    "Workflow execution ID cannot be null"
            );
        }

        List<TaskDependencyData> dependencies = new ArrayList<>();

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement =
                     connection.prepareStatement(
                             FIND_BY_WORKFLOW_ID_SQL
                     )) {

            statement.setObject(1, workflowExecutionId);

            try (ResultSet resultSet = statement.executeQuery()) {

                while (resultSet.next()) {

                    dependencies.add(
                            new TaskDependencyData(
                                    resultSet.getObject(
                                            "workflow_execution_id",
                                            UUID.class
                                    ),
                                    resultSet.getString("task_id"),
                                    resultSet.getString(
                                            "depends_on_task_id"
                                    )
                            )
                    );
                }
            }
        }

        return dependencies;
    }
}
