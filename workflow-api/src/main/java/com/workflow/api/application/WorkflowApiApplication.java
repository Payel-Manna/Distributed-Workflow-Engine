
package com.workflow.api.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.workflow.api.http.WorkflowApiServer;
import com.workflow.api.service.WorkflowQueryService;
import com.workflow.api.service.WorkflowSubmissionService;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.persistence.service.WorkflowCancellationService;
import com.workflow.persistence.service.WorkflowPersistenceService;

import java.sql.Connection;
import java.util.concurrent.CountDownLatch;

public final class WorkflowApiApplication {

    private WorkflowApiApplication() {
    }

    public static void main(String[] args) throws Exception {

        // 1. Apply database migrations.
        DatabaseMigrator.migrate();

        // 2. Load database configuration.
        DatabaseConfig databaseConfig =
                DatabaseConfig.fromEnvironment();

        DatabaseConnectionFactory connectionFactory =
                new DatabaseConnectionFactory(databaseConfig);

        // 3. Verify database connectivity.
        try (Connection ignored = connectionFactory.getConnection()) {
            System.out.println("PostgreSQL connection successful.");
        }

        // 4. Configure JSON serialization.
        ObjectMapper objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        // 5. Initialize repositories.
        PostgresWorkflowExecutionRepository workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        PostgresTaskExecutionRepository taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        PostgresTaskDependencyRepository dependencyRepository =
                new PostgresTaskDependencyRepository(connectionFactory);

        // 6. Initialize workflow serialization.
        WorkflowDefinitionSerializer serializer =
                new WorkflowDefinitionSerializer(objectMapper);

        // 7. Initialize persistence service.
        WorkflowPersistenceService persistenceService =
                new WorkflowPersistenceService(
                        connectionFactory,
                        workflowRepository,
                        taskRepository,
                        dependencyRepository
                );

        // 8. Initialize workflow submission service.
        WorkflowSubmissionService submissionService =
                new WorkflowSubmissionService(
                        objectMapper,
                        serializer,
                        persistenceService
                );

        // 9. Initialize workflow query service.
        WorkflowQueryService queryService =
                new WorkflowQueryService(
                        workflowRepository,
                        taskRepository
                );

        // 10. Initialize workflow cancellation service.
        WorkflowCancellationService cancellationService =
                new WorkflowCancellationService(
                        connectionFactory,
                        workflowRepository,
                        taskRepository
                );

        // 11. Read API configuration.
        String host = System.getenv().getOrDefault(
                "WORKFLOW_API_HOST",
                "0.0.0.0"
        );

        int port = Integer.parseInt(
                System.getenv().getOrDefault(
                        "WORKFLOW_API_PORT",
                        "8080"
                )
        );

        // 12. Start API server with cancellation support.
        WorkflowApiServer server = new WorkflowApiServer(
                host,
                port,
                objectMapper,
                submissionService,
                queryService,
                cancellationService
        );

        CountDownLatch shutdownLatch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    System.out.println("Stopping Workflow API...");
                    server.close();
                    shutdownLatch.countDown();
                })
        );

        server.start();

        System.out.println();
        System.out.println("======================================");
        System.out.println(" Workflow API Application Started");
        System.out.println("======================================");
        System.out.println("POST http://localhost:" + port + "/api/workflows");
        System.out.println("GET  http://localhost:" + port + "/api/workflows/{id}");
        System.out.println("GET  http://localhost:" + port + "/api/workflows/{id}/tasks");
        System.out.println("POST http://localhost:" + port + "/api/workflows/{id}/cancel");
        System.out.println("GET  http://localhost:" + port + "/health");
        System.out.println("======================================");

        shutdownLatch.await();
    }
}
