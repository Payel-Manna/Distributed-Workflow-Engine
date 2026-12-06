
package com.workflow.persistence.config;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.output.MigrateResult;

public final class DatabaseMigrator {

    private DatabaseMigrator() {
    }

    public static MigrateResult migrate() {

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

        Flyway flyway = Flyway.configure()
                .dataSource(url, username, password)
                .locations("classpath:db/migration")
                .validateMigrationNaming(true)
                .load();

        MigrateResult result = flyway.migrate();

        System.out.println("Flyway migration completed.");
        System.out.println(
                "Migrations applied: " + result.migrationsExecuted
        );

        return result;
    }

    public static void main(String[] args) {
        migrate();
    }
}
