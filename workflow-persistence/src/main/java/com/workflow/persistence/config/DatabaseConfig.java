
package com.workflow.persistence.config;

public record DatabaseConfig(
        String url,
        String username,
        String password
) {

    public DatabaseConfig {
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("Database URL cannot be empty");
        }

        if (username == null || username.isBlank()) {
            throw new IllegalArgumentException("Database username cannot be empty");
        }

        if (password == null) {
            throw new IllegalArgumentException("Database password cannot be null");
        }
    }

    public static DatabaseConfig fromEnvironment() {
        String url = System.getenv().getOrDefault(
                "WORKFLOW_DB_URL",
                "jdbc:postgresql://127.0.0.1:5433/workflow_engine"
        );

        String username = System.getenv().getOrDefault(
                "WORKFLOW_DB_USERNAME",
                "workflow_user"
        );

        String password = System.getenv().getOrDefault(
                "WORKFLOW_DB_PASSWORD",
                "workflow_password"
        );

        return new DatabaseConfig(url, username, password);
    }
}

