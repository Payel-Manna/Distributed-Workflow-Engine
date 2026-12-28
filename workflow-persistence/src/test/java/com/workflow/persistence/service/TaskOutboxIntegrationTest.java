package com.workflow.persistence.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import com.workflow.core.execution.TaskResult;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.messaging.RabbitTaskReadyConsumer;
import com.workflow.messaging.RabbitTaskReadyPublisher;
import com.workflow.messaging.TaskReadyEvent;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.*;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class TaskOutboxIntegrationTest {

    private static final String TRACEPARENT =
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    private DatabaseConnectionFactory connectionFactory;
    private PostgresWorkflowExecutionRepository workflows;
    private PostgresTaskExecutionRepository tasks;

    private final Set<UUID> workflowIds = new HashSet<>();
    private final Set<UUID> workerIds = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void setUp() {
        DatabaseMigrator.migrate();
        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment());
        workflows = new PostgresWorkflowExecutionRepository(connectionFactory);
        tasks = new PostgresTaskExecutionRepository(connectionFactory);
    }

    @AfterEach
    void cleanUp() throws SQLException {
        try {
            IntegrationTestCleanup.deleteFixtures(
                    connectionFactory, workflowIds, workerIds);
        } finally {
            connectionFactory.close();
        }
    }

    @Test
    void shouldPersistTraceContextWithWorkflow() throws Exception {
        TaskExecutionData task = createWorkflow("PENDING", null);

        WorkflowExecutionData stored = workflows
                .findById(task.workflowExecutionId()).orElseThrow();

        assertEquals(TRACEPARENT, stored.traceparent());
        assertEquals("vendor=value", stored.tracestate());
    }

    @Test
    void shouldPublishEventForReadyTaskExactlyOnce() throws Exception {
        TaskExecutionData task = createWorkflow("READY", null);
        List<TaskReadyEvent> published = new CopyOnWriteArrayList<>();

        try (OutboxRelay relay = new OutboxRelay(
                connectionFactory, published::addAll, 1000)) {
            relay.relayOnce();
            relay.relayOnce();
        }

        List<TaskReadyEvent> mine = eventsFor(published, task);
        assertEquals(1, mine.size());
        assertEquals(TRACEPARENT, mine.get(0).traceparent());
    }

    @Test
    void shouldHoldEventUntilRetryTime() throws Exception {
        TaskExecutionData task = createWorkflow(
                "READY", Instant.now().plusSeconds(600));
        List<TaskReadyEvent> published = new CopyOnWriteArrayList<>();

        try (OutboxRelay relay = new OutboxRelay(
                connectionFactory, published::addAll, 1000)) {
            relay.relayOnce();
        }

        assertTrue(eventsFor(published, task).isEmpty());
    }

    @Test
    void shouldKeepEventWhenBrokerRejectsIt() throws Exception {
        TaskExecutionData task = createWorkflow("READY", null);

        try (OutboxRelay failing = new OutboxRelay(connectionFactory,
                events -> {
                    throw new IllegalStateException("broker down");
                }, 1000)) {
            assertThrows(IllegalStateException.class, failing::relayOnce);
        }

        List<TaskReadyEvent> published = new CopyOnWriteArrayList<>();
        try (OutboxRelay relay = new OutboxRelay(
                connectionFactory, published::addAll, 1000)) {
            relay.relayOnce();
        }

        assertEquals(1, eventsFor(published, task).size());
    }

    @Test
    void shouldNotPublishRowLockedByAnotherRelay() throws Exception {
        TaskExecutionData task = createWorkflow("READY", null);
        List<TaskReadyEvent> first = new CopyOnWriteArrayList<>();
        List<TaskReadyEvent> second = new CopyOnWriteArrayList<>();
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (OutboxRelay slow = new OutboxRelay(connectionFactory,
                     events -> {
                         first.addAll(events);
                         locked.countDown();
                         release.await(10, TimeUnit.SECONDS);
                     }, 1000);
             OutboxRelay other = new OutboxRelay(
                     connectionFactory, second::addAll, 1000)) {

            Future<Integer> running = executor.submit(slow::relayOnce);
            assertTrue(locked.await(5, TimeUnit.SECONDS));

            other.relayOnce();
            release.countDown();
            running.get(10, TimeUnit.SECONDS);

        } finally {
            release.countDown();
            executor.shutdownNow();
        }

        assertEquals(1, eventsFor(first, task).size());
        assertTrue(eventsFor(second, task).isEmpty());
    }

    @Test
    void shouldWakeWorkerThroughRabbitMqAndCompleteTask() throws Exception {
        String uri = System.getenv().getOrDefault(
                "WORKFLOW_RABBITMQ_URI", "amqp://guest:guest@127.0.0.1:5672");
        Assumptions.assumeTrue(brokerReachable(uri), "RabbitMQ not running");

        WorkerExecutionLoop loop = createLoop();
        var registry = new WorkerRegistryService(
                new PostgresWorkerRepository(connectionFactory),
                Duration.ofSeconds(30));
        UUID workerId = registry.register(
                "outbox-worker-" + UUID.randomUUID(), "localhost").id();
        workerIds.add(workerId);

        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (RabbitTaskReadyPublisher publisher =
                     new RabbitTaskReadyPublisher(uri);
             RabbitTaskReadyConsumer consumer =
                     new RabbitTaskReadyConsumer(uri, loop::wakeUp);
             OutboxRelay relay =
                     new OutboxRelay(connectionFactory, publisher, 100)) {

            consumer.start();

            // A 60 s poll interval: only a message can wake the worker in time.
            Future<?> running = executor.submit(() -> {
                loop.run(workerId, Duration.ofSeconds(30),
                        Duration.ofSeconds(60), 1);
                return null;
            });
            Thread.sleep(1_000);

            TaskExecutionData task = createWorkflow("READY", null);
            relay.relayOnce();

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            String status = "READY";
            while (!"COMPLETED".equals(status) && System.nanoTime() < deadline) {
                Thread.sleep(50);
                status = tasks.findById(task.id()).orElseThrow().status();
            }

            loop.stop();
            running.get(10, TimeUnit.SECONDS);
            assertEquals("COMPLETED", status);

        } finally {
            loop.stop();
            executor.shutdownNow();
        }
    }

    private WorkerExecutionLoop createLoop() {
        var attempts = new PostgresTaskAttemptRepository(connectionFactory);
        var leases = new PostgresWorkerLeaseRepository(connectionFactory);
        var mapper = new ObjectMapper();
        var leaseService = new WorkerLeaseService(
                leases,
                new PostgresWorkerRepository(connectionFactory),
                tasks,
                connectionFactory);

        var executor = new WorkerTaskExecutor(
                connectionFactory, workflows, tasks,
                new PostgresTaskDependencyRepository(connectionFactory),
                attempts, leases, leaseService,
                new WorkflowDefinitionSerializer(mapper), mapper,
                Map.of("task-1", context -> TaskResult.of(Map.of("ok", true))));

        return new WorkerExecutionLoop(
                new WorkerPollingService(new TaskClaimService(
                        connectionFactory, tasks, attempts,
                        leaseService, workflows)),
                executor);
    }

    private static boolean brokerReachable(String uri) {
        try {
            ConnectionFactory factory = new ConnectionFactory();
            factory.setUri(uri);
            factory.setConnectionTimeout(1_000);
            factory.newConnection().close();
            return true;
        } catch (Exception exception) {
            return false;
        }
    }

    private static List<TaskReadyEvent> eventsFor(
            List<TaskReadyEvent> events, TaskExecutionData task) {
        return events.stream()
                .filter(event -> event.taskExecutionId().equals(task.id()))
                .toList();
    }

    private TaskExecutionData createWorkflow(
            String taskStatus, Instant nextRetryAt) throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        UUID workflowId = UUID.randomUUID();
        String definition = new WorkflowDefinitionSerializer(new ObjectMapper())
                .serialize(new WorkflowDefinition("outbox-test",
                        List.of(new TaskDefinition("task-1", List.of()))));

        workflowIds.add(workflowId);
        workflows.save(new WorkflowExecutionData(
                workflowId, "outbox-test", "CREATED", definition, now,
                null, null, null, 0, 0, null, null,
                TRACEPARENT, "vendor=value"));

        TaskExecutionData task = new TaskExecutionData(
                UUID.randomUUID(), workflowId, "task-1", taskStatus,
                null, null, null, "{}", null, 0, nextRetryAt);
        tasks.save(task);
        return task;
    }
}
