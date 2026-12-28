package com.workflow.persistence.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.messaging.RabbitTaskReadyConsumer;
import com.workflow.observability.PrometheusMetricsServer;
import com.workflow.observability.WorkflowMetrics;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.service.LeaseRenewalService;
import com.workflow.persistence.service.ReadyQueueMetricsRefresher;
import com.workflow.persistence.service.TaskClaimService;
import com.workflow.persistence.service.WorkerExecutionLoop;
import com.workflow.persistence.service.WorkerLeaseService;
import com.workflow.persistence.service.WorkerPollingService;
import com.workflow.persistence.service.WorkerRegistryService;
import com.workflow.persistence.service.WorkerRuntime;
import com.workflow.persistence.service.WorkerTaskExecutor;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import com.workflow.observability.WorkflowTracing;

public final class WorkflowWorkerApplication {

    private WorkflowWorkerApplication() {
    }

    public static void main(String[] args) throws Exception {

        // 1. Apply pending database migrations.
        DatabaseMigrator.migrate();

        // 2. Connect to PostgreSQL.
        DatabaseConfig databaseConfig =
                DatabaseConfig.fromEnvironment();

        DatabaseConnectionFactory connectionFactory =
                new DatabaseConnectionFactory(databaseConfig);

        try (Connection ignored = connectionFactory.getConnection()) {
            System.out.println("PostgreSQL connection successful.");
        }

        // 3. Initialize shared application infrastructure.
        ObjectMapper objectMapper = new ObjectMapper();

        WorkflowDefinitionSerializer serializer =
                new WorkflowDefinitionSerializer(objectMapper);

        PrometheusMeterRegistry registry =
                new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        WorkflowMetrics metrics = new WorkflowMetrics(registry);
        
        WorkflowTracing tracing =WorkflowTracing.create("workflow-worker");
        // 4. Initialize PostgreSQL repositories.
        PostgresWorkflowExecutionRepository workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        PostgresTaskExecutionRepository taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        PostgresTaskDependencyRepository dependencyRepository =
                new PostgresTaskDependencyRepository(connectionFactory);

        PostgresTaskAttemptRepository attemptRepository =
                new PostgresTaskAttemptRepository(connectionFactory);

        PostgresWorkerRepository workerRepository =
                new PostgresWorkerRepository(connectionFactory);

        PostgresWorkerLeaseRepository leaseRepository =
                new PostgresWorkerLeaseRepository(connectionFactory);

        // 5. Initialize lease and task-claim services.
        WorkerLeaseService leaseService =
                new WorkerLeaseService(
                        leaseRepository,
                        workerRepository,
                        taskRepository,
                        connectionFactory
                );

        TaskClaimService claimService =
                new TaskClaimService(
                        connectionFactory,
                        taskRepository,
                        attemptRepository,
                        leaseService,
                        workflowRepository
                );

        WorkerPollingService pollingService =
                new WorkerPollingService(claimService);

        // 6. Register actual task handlers.
        var handlers = DemoTaskHandlers.create();

        if (handlers.isEmpty()) {
            throw new IllegalStateException(
                    "Cannot start a worker without task handlers."
            );
        }

        // 7. Initialize task execution.
        WorkerTaskExecutor taskExecutor =
                new WorkerTaskExecutor(
                        connectionFactory,
                        workflowRepository,
                        taskRepository,
                        dependencyRepository,
                        attemptRepository,
                        leaseRepository,
                        leaseService,
                        serializer,
                        objectMapper,
                        handlers,
                        metrics,
                        tracing
                );

        WorkerExecutionLoop executionLoop =
                new WorkerExecutionLoop(
                        pollingService,
                        taskExecutor
                );

        // 8. Initialize worker registration and runtime.
        String workerName = env(
                "WORKFLOW_WORKER_NAME",
                "workflow-worker-1"
        );

        String hostname = env(
                "WORKFLOW_WORKER_HOSTNAME",
                "localhost"
        );

        Duration heartbeatInterval = Duration.ofSeconds(
                envLong("WORKFLOW_HEARTBEAT_INTERVAL_SECONDS", 10)
        );

        Duration heartbeatTimeout = Duration.ofSeconds(
                envLong("WORKFLOW_HEARTBEAT_TIMEOUT_SECONDS", 30)
        );

        Duration leaseDuration = Duration.ofSeconds(
                envLong("WORKFLOW_LEASE_DURATION_SECONDS", 30)
        );

        Duration idlePollInterval = Duration.ofMillis(
                envLong("WORKFLOW_IDLE_POLL_INTERVAL_MILLIS", 500)
        );

        int metricsPort = (int) envLong(
                "WORKFLOW_METRICS_PORT",
                9464
        );
        int maxConcurrency = Math.toIntExact(
        envLong("WORKFLOW_MAX_CONCURRENCY", 1)
  );

        WorkerRegistryService workerRegistry =
                new WorkerRegistryService(
                        workerRepository,
                        heartbeatTimeout
                );

        WorkerRuntime workerRuntime =
                new WorkerRuntime(
                        workerRegistry,
                        executionLoop,
                        workerName,
                        hostname,
                        heartbeatInterval,
                        metrics,
                        maxConcurrency
                );

        // 9. Start the ready-queue metrics refresher.
        ReadyQueueMetricsRefresher queueRefresher =
                new ReadyQueueMetricsRefresher(
                        taskRepository,
                        metrics,
                        Duration.ofSeconds(5)
                );

        // 10. Start the Prometheus HTTP endpoint.
        PrometheusMetricsServer metricsServer =
                new PrometheusMetricsServer(
                        registry,
                        "0.0.0.0",
                        metricsPort
                );

        // Optional: without WORKFLOW_RABBITMQ_URI the worker only polls.
        String rabbitUri = env("WORKFLOW_RABBITMQ_URI", "");

        RabbitTaskReadyConsumer consumer = rabbitUri.isEmpty()
                ? null
                : new RabbitTaskReadyConsumer(rabbitUri, executionLoop::wakeUp);

        AtomicBoolean closed = new AtomicBoolean(false);

        Runnable cleanup = () -> {
            if (!closed.compareAndSet(false, true)) {
                return;
            }

            System.out.println("Closing worker application resources...");

            if (consumer != null) {
                consumer.close();
            }
            queueRefresher.close();
            metricsServer.close();
            tracing.close();
            registry.close();
        };

        CountDownLatch workerStopped = new CountDownLatch(1);

        AtomicReference<Throwable> workerFailure =
                new AtomicReference<>();

        Thread workerThread = new Thread(
                () -> {
                    try {
                        workerRuntime.run(
                                leaseDuration,
                                idlePollInterval
                        );
                    } catch (Throwable exception) {
                        workerFailure.set(exception);
                    } finally {
                        workerStopped.countDown();
                    }
                },
                "workflow-worker-runtime"
        );

        // 11. Graceful shutdown.
        Thread shutdownHook = new Thread(
                () -> {
                    System.out.println(
                            "Shutdown requested. Stopping worker..."
                    );

                    workerRuntime.stop();

                    try {
                        workerThread.join(
                                TimeUnit.SECONDS.toMillis(60)
                        );
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                    }

                    cleanup.run();
                },
                "workflow-worker-shutdown"
        );

        Runtime.getRuntime().addShutdownHook(shutdownHook);

        try {
            queueRefresher.refreshNow();
            queueRefresher.start();

            metricsServer.start();

            if (consumer != null) {
                consumer.start();
            }

            System.out.println();
            System.out.println("======================================");
            System.out.println(" Workflow Worker Application Started");
            System.out.println("======================================");
            System.out.println("Worker: " + workerName);
            System.out.println("Hostname: " + hostname);
            System.out.println("Metrics: http://localhost:" + metricsPort + "/metrics");
            System.out.println("Lease duration: " + leaseDuration);
            System.out.println("Heartbeat interval: " + heartbeatInterval);
            System.out.println("Maximum task concurrency: " + maxConcurrency);
            System.out.println("Registered handlers: " + handlers.keySet());
            System.out.println("======================================");
            System.out.println();

            workerThread.start();

            workerStopped.await();

            Throwable failure = workerFailure.get();

            if (failure != null) {
                throw new IllegalStateException(
                        "Worker runtime terminated unexpectedly.",
                        failure
                );
            }

        } finally {
            workerRuntime.stop();
            cleanup.run();
        }
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        return value;
    }

    private static long envLong(String name, long defaultValue) {
        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        long parsed = Long.parseLong(value);

        if (parsed <= 0) {
            throw new IllegalArgumentException(
                    name + " must be greater than zero."
            );
        }

        return parsed;
    }
}