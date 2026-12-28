
package com.workflow.api.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.workflow.api.http.WorkflowApiServer;
import com.workflow.api.service.WorkflowQueryService;
import com.workflow.api.service.WorkflowSubmissionService;
import com.workflow.messaging.RabbitTaskReadyPublisher;
import com.workflow.observability.PrometheusMetricsServer;
import com.workflow.observability.WorkflowMetrics;
import com.workflow.observability.WorkflowTracing;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.persistence.service.WorkflowCancellationService;
import com.workflow.persistence.service.WorkflowDeadlineMonitor;
import com.workflow.persistence.service.WorkflowPersistenceService;
import com.workflow.persistence.service.WorkflowPauseService;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.service.OutboxRelay;
import com.workflow.recovery.WorkerCrashRecoveryMonitor;
import com.workflow.recovery.WorkerCrashRecoveryService;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.sql.Connection;
import java.time.Duration;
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
         
        WorkflowTracing tracing =
        WorkflowTracing.create("workflow-api");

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
                        persistenceService,
                        tracing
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

        WorkflowPauseService pauseService =
        new WorkflowPauseService(
                connectionFactory,
                workflowRepository,
                taskRepository
        );

        // 11. Initialize deadline monitor.
        WorkflowDeadlineMonitor deadlineMonitor =
                new WorkflowDeadlineMonitor(
                        workflowRepository,
                        cancellationService
                );

        // Recover tasks abandoned by crashed workers.
        PrometheusMeterRegistry registry =
                new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        PrometheusMetricsServer metricsServer = new PrometheusMetricsServer(
                registry,
                "0.0.0.0",
                Integer.parseInt(System.getenv().getOrDefault(
                        "WORKFLOW_API_METRICS_PORT", "9465"))
        );

        WorkerCrashRecoveryMonitor recoveryMonitor =
                new WorkerCrashRecoveryMonitor(
                        new WorkerCrashRecoveryService(
                                connectionFactory,
                                new PostgresWorkerLeaseRepository(connectionFactory),
                                taskRepository,
                                new PostgresTaskAttemptRepository(connectionFactory),
                                workflowRepository,
                                serializer,
                                new WorkflowMetrics(registry),
                                tracing
                        ),
                        Duration.ofSeconds(5)
                );

        // Publish outbox events only when a broker is configured.
        String rabbitUri = System.getenv("WORKFLOW_RABBITMQ_URI");

        RabbitTaskReadyPublisher publisher =
                rabbitUri == null || rabbitUri.isBlank()
                        ? null
                        : new RabbitTaskReadyPublisher(rabbitUri);

        OutboxRelay outboxRelay = publisher == null
                ? null
                : new OutboxRelay(connectionFactory, publisher, 100);

        // 12. Read API configuration.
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

        // 13. Initialize API server.
        WorkflowApiServer server = new WorkflowApiServer(
                host,
                port,
                objectMapper,
                submissionService,
                queryService,
                cancellationService,
                pauseService
        );

        server.addBrokerHealthCheck(publisher == null
                ? () -> "DISABLED"
                : () -> publisher.isReachable() ? "UP" : "DOWN");

        CountDownLatch shutdownLatch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    System.out.println("Stopping Workflow API...");

                    if (outboxRelay != null) {
                        outboxRelay.close();
                        publisher.close();
                    }
                    recoveryMonitor.close();
                    metricsServer.close();
                    registry.close();
                    deadlineMonitor.close();
                    server.close();
                    tracing.close();
                    shutdownLatch.countDown();
                    
                })
        );

        // 14. Start deadline monitor and API.
        deadlineMonitor.start();
        recoveryMonitor.start();
        metricsServer.start();
        if (outboxRelay != null) {
            outboxRelay.start(200);
        }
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
        System.out.println("POST http://localhost:" + port
        + "/api/workflows/{id}/pause");
System.out.println("POST http://localhost:" + port
        + "/api/workflows/{id}/resume");
        System.out.println("Deadline monitor: ENABLED");
        System.out.println("======================================");

        shutdownLatch.await();
    }
}
