
package com.workflow.persistence.connection;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.workflow.persistence.config.DatabaseConfig;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

public final class DatabaseConnectionFactory implements AutoCloseable {

    private final HikariDataSource dataSource;

    public DatabaseConnectionFactory(DatabaseConfig config) {
        Objects.requireNonNull(config, "Database config cannot be null");

        HikariConfig hikariConfig = new HikariConfig();

        hikariConfig.setJdbcUrl(config.url());
        hikariConfig.setUsername(config.username());
        hikariConfig.setPassword(config.password());

        hikariConfig.setPoolName("workflow-db-pool");

        // Bounded pool: suitable starting point for this application.
        hikariConfig.setMaximumPoolSize(10);
        hikariConfig.setMinimumIdle(0);

        // Connection lifecycle.
        hikariConfig.setConnectionTimeout(10_000);
        hikariConfig.setValidationTimeout(5_000);
        hikariConfig.setIdleTimeout(60_000);
        hikariConfig.setMaxLifetime(1_800_000);

        this.dataSource = new HikariDataSource(hikariConfig);
    }

    public Connection getConnection() throws SQLException {
        return dataSource.getConnection();
    }

    @Override
    public void close() {
        if (!dataSource.isClosed()) {
            dataSource.close();
        }
    }
}
