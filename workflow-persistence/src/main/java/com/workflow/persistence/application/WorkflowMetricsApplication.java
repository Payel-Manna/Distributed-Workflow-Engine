package com.workflow.persistence.application;

import com.workflow.observability.PrometheusMetricsServer;
import com.workflow.observability.WorkflowMetrics;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.service.ReadyQueueMetricsRefresher;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

public final class WorkflowMetricsApplication {

    private WorkflowMetricsApplication() {
    }

    public static void main(String[] args) throws Exception {

        // 1. Database configuration
        DatabaseConfig databaseConfig =
                DatabaseConfig.fromEnvironment();

        DatabaseConnectionFactory connectionFactory =
                new DatabaseConnectionFactory(databaseConfig);

        // 2. Verify database connectivity
        try (Connection ignored = connectionFactory.getConnection()) {
            System.out.println("PostgreSQL connection successful.");
        }

        // 3. Create Prometheus registry
        PrometheusMeterRegistry registry =
                new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        WorkflowMetrics metrics = new WorkflowMetrics(registry);

        // 4. Create task repository
        TaskExecutionRepository taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        // 5. Create queue metrics refresher
        ReadyQueueMetricsRefresher queueRefresher =
                new ReadyQueueMetricsRefresher(
                        taskRepository,
                        metrics,
                        Duration.ofSeconds(5)
                );

        // 6. Create Prometheus HTTP server
        PrometheusMetricsServer metricsServer =
                new PrometheusMetricsServer(
                        registry,
                        "0.0.0.0",
                        9464
                );

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        AtomicBoolean closed = new AtomicBoolean(false);

        Runnable shutdown = () -> {
            if (!closed.compareAndSet(false, true)) {
                return;
            }

            System.out.println("Shutting down metrics application...");

            queueRefresher.close();
            metricsServer.close();
            registry.close();

            shutdownLatch.countDown();
        };

        Runtime.getRuntime().addShutdownHook(
                new Thread(shutdown, "workflow-metrics-shutdown")
        );

        try {
            // Get the initial queue depth before exposing metrics.
            queueRefresher.refreshNow();

            // Start HTTP endpoint.
            metricsServer.start();

            // Start periodic queue refresh.
            queueRefresher.start();

            System.out.println();
            System.out.println("Workflow metrics application started.");
            System.out.println("Metrics endpoint: http://localhost:9464/metrics");
            System.out.println("Queue refresh interval: 5 seconds");
            System.out.println("Waiting for shutdown...");
            System.out.println();

            shutdownLatch.await();

        } finally {
            shutdown.run();
        }
    }
}
