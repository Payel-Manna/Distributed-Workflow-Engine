
package com.workflow.persistence.connection;

import com.workflow.persistence.config.DatabaseConfig;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

public final class DatabaseConnectionCheck {

    private DatabaseConnectionCheck() {
    }

    public static void main(String[] args) throws Exception {

        DatabaseConfig config = DatabaseConfig.fromEnvironment();

        DatabaseConnectionFactory factory =
                new DatabaseConnectionFactory(config);

        try (Connection connection = factory.getConnection();
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(
                     "SELECT current_database(), current_user"
             )) {

            if (resultSet.next()) {
                System.out.println("Database connection successful!");
                System.out.println("Database: " + resultSet.getString(1));
                System.out.println("User: " + resultSet.getString(2));
            }
        }
    }
}

