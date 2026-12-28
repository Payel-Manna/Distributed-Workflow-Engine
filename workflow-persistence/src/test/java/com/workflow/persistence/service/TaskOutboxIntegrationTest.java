package com.workflow.persistence.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;
import com.workflow.messaging.RabbitTopology;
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
import com.workflow.worker.model.Worker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class TaskOutboxIntegrationTest {

    private static final String TRACEPARENT =
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    private DatabaseConnectionFactory connectionFactory;
    private PostgresWorkflowExecutionRepository workflows;
    private PostgresTaskExecutionRepository tasks;

    private final Set<UUID> workflowIds = new HashSet<>();
    private final AtomicInteger handlerRuns = new AtomicInteger();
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

    @Test
    void shouldKeepRunningAfterDatabaseErrorWhilePolling() throws Exception {
        TaskExecutionData task = createWorkflow("READY", null);
        assertCompletesDespiteFailure(task, 2, 0);
    }

    @Test
    void shouldKeepRunningWhenOneExecutionCannotBePersisted() throws Exception {
        createWorkflow("READY", null);
        TaskExecutionData second = createWorkflow("READY", null);
        assertCompletesDespiteFailure(second, 0, 1);
    }

    @Test
    void shouldKeepRunningAfterHeartbeatDatabaseError() throws Exception {
        var heartbeats = new AtomicInteger();
        var registry = new WorkerRegistryService(
                new PostgresWorkerRepository(connectionFactory),
                Duration.ofSeconds(30)) {
            @Override
            public Worker heartbeat(UUID workerId, Instant heartbeatAt)
                    throws SQLException {
                if (heartbeats.incrementAndGet() == 1) {
                    throw new SQLException("simulated database outage");
                }
                return super.heartbeat(workerId, heartbeatAt);
            }
        };

        var runtime = new WorkerRuntime(registry, createLoop(),
                "heartbeat-" + UUID.randomUUID(), "localhost",
                Duration.ofMillis(100));
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try {
            Future<?> running = executor.submit(() -> {
                runtime.run(Duration.ofSeconds(30), Duration.ofMillis(20));
                return null;
            });

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (heartbeats.get() < 3) {
                assertTrue(System.nanoTime() < deadline, "heartbeats stopped");
                Thread.sleep(20);
            }
            workerIds.add(runtime.getWorkerId());
            assertTrue(runtime.isRunning());

            runtime.stop();
            running.get(10, TimeUnit.SECONDS);
        } finally {
            runtime.stop();
            executor.shutdownNow();
        }
    }

    private void assertCompletesDespiteFailure(
            TaskExecutionData task, int pollFailures, int executionFailures)
            throws Exception {
        UUID workerId = new WorkerRegistryService(
                new PostgresWorkerRepository(connectionFactory),
                Duration.ofSeconds(30))
                .register("resilient-" + UUID.randomUUID(), "localhost").id();
        workerIds.add(workerId);

        WorkerExecutionLoop loop = createLoop(pollFailures, executionFailures);
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try {
            Future<?> running = executor.submit(() -> {
                loop.run(workerId, Duration.ofSeconds(30),
                        Duration.ofMillis(20), 1);
                return null;
            });

            awaitCompletion(task);
            assertFalse(running.isDone(), "worker loop must still be running");

            loop.stop();
            running.get(10, TimeUnit.SECONDS);
        } finally {
            loop.stop();
            executor.shutdownNow();
        }
    }

    private void awaitCompletion(TaskExecutionData task) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

        while (!"COMPLETED".equals(
                tasks.findById(task.id()).orElseThrow().status())) {
            assertTrue(System.nanoTime() < deadline, "task did not complete");
            Thread.sleep(50);
        }
    }

    private WorkerExecutionLoop createLoop() {
        return createLoop(0, 0);
    }

    private WorkerExecutionLoop createLoop(
            int pollFailures, int executionFailures) {
        var remainingPollFailures = new AtomicInteger(pollFailures);
        var remainingExecutionFailures = new AtomicInteger(executionFailures);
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
                Map.of("task-1", context -> {
                    handlerRuns.incrementAndGet();
                    return TaskResult.of(Map.of("ok", true));
                })) {
            @Override
            public TaskExecutionData execute(TaskClaim claim)
                    throws SQLException {
                if (remainingExecutionFailures.getAndDecrement() > 0) {
                    throw new SQLException("simulated failure saving result");
                }
                return super.execute(claim);
            }
        };

        var polling = new WorkerPollingService(new TaskClaimService(
                connectionFactory, tasks, attempts, leaseService, workflows)) {
            @Override
            public Optional<TaskClaim> pollOnce(
                    UUID workerId, Instant now, Duration leaseDuration)
                    throws SQLException {
                if (remainingPollFailures.getAndDecrement() > 0) {
                    throw new SQLException("simulated database outage");
                }
                return super.pollOnce(workerId, now, leaseDuration);
            }
        };

        return new WorkerExecutionLoop(polling, executor);
    }

    @Test
    void duplicateMessagesShouldExecuteTaskOnlyOnce() throws Exception {
        String uri = requireBroker();
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try (IdleWorker first = new IdleWorker(executor);
             IdleWorker second = new IdleWorker(executor);
             RabbitTaskReadyConsumer one =
                     new RabbitTaskReadyConsumer(uri, first.loop::wakeUp);
             RabbitTaskReadyConsumer two =
                     new RabbitTaskReadyConsumer(uri, second.loop::wakeUp);
             RabbitTaskReadyPublisher publisher =
                     new RabbitTaskReadyPublisher(uri)) {

            one.start();
            two.start();
            Thread.sleep(1_000);

            TaskExecutionData task = createWorkflow("READY", null);
            publisher.publish(Collections.nCopies(5, eventFor(task)));

            awaitCompletion(task);
            Thread.sleep(1_000); // let the remaining copies arrive

            assertEquals(1, handlerRuns.get());
            assertEquals(1, new PostgresTaskAttemptRepository(connectionFactory)
                    .findByTaskExecutionId(task.id()).size());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void messageShouldBeRedeliveredWhenConsumerDiesBeforeAck()
            throws Exception {
        String uri = requireBroker();
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (IdleWorker worker = new IdleWorker(executor);
             RabbitTaskReadyPublisher publisher =
                     new RabbitTaskReadyPublisher(uri)) {

            TaskExecutionData task = createWorkflow("READY", null);
            TaskReadyEvent event = eventFor(task);
            publisher.publish(List.of(event));

            // Receive without acknowledging, then drop the connection.
            try (Connection connection = connect(uri)) {
                awaitMessage(connection.createChannel(),
                        RabbitTopology.QUEUE, event.toJson());
            }
            assertEquals("READY",
                    tasks.findById(task.id()).orElseThrow().status());

            try (RabbitTaskReadyConsumer consumer =
                         new RabbitTaskReadyConsumer(uri, worker.loop::wakeUp)) {
                consumer.start();
                awaitCompletion(task);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void malformedMessageShouldBeDeadLettered() throws Exception {
        String uri = requireBroker();
        byte[] garbage = ("not-json-" + UUID.randomUUID())
                .getBytes(StandardCharsets.UTF_8);

        try (Connection connection = connect(uri);
             RabbitTaskReadyConsumer consumer =
                     new RabbitTaskReadyConsumer(uri, () -> { })) {
            Channel channel = connection.createChannel();
            RabbitTopology.declare(channel);
            channel.basicPublish(RabbitTopology.EXCHANGE,
                    RabbitTopology.ROUTING_KEY, null, garbage);

            consumer.start();

            GetResponse dead = awaitMessage(
                    channel, RabbitTopology.DEAD_LETTER_QUEUE, garbage);
            channel.basicAck(dead.getEnvelope().getDeliveryTag(), false);
        }
    }

    @Test
    void messagingShouldResumeAfterBrokerOutage() throws Exception {
        String uri = requireBroker();
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (BrokerProxy proxy = new BrokerProxy(URI.create(uri));
             IdleWorker worker = new IdleWorker(executor);
             RabbitTaskReadyPublisher publisher =
                     new RabbitTaskReadyPublisher(proxy.uri());
             RabbitTaskReadyConsumer consumer =
                     new RabbitTaskReadyConsumer(proxy.uri(), worker.loop::wakeUp);
             OutboxRelay relay =
                     new OutboxRelay(connectionFactory, publisher, 100)) {

            consumer.start();
            assertTrue(publisher.isReachable());
            Thread.sleep(1_000);

            proxy.cut();
            TaskExecutionData task = createWorkflow("READY", null);
            assertThrows(Exception.class, relay::relayOnce);
            assertFalse(publisher.isReachable());

            proxy.restore();
            assertTrue(publisher.isReachable());
            assertEquals(1, relay.relayOnce());

            // Needs the consumer to have reconnected on its own.
            awaitCompletion(task);
        } finally {
            executor.shutdownNow();
        }
    }

    /** A running worker that will not poll again for 60 seconds. */
    private final class IdleWorker implements AutoCloseable {
        final WorkerExecutionLoop loop = createLoop();
        private final Future<?> running;

        IdleWorker(ExecutorService executor) throws Exception {
            UUID workerId = new WorkerRegistryService(
                    new PostgresWorkerRepository(connectionFactory),
                    Duration.ofSeconds(30))
                    .register("idle-" + UUID.randomUUID(), "localhost").id();
            workerIds.add(workerId);
            running = executor.submit(() -> {
                loop.run(workerId, Duration.ofSeconds(30),
                        Duration.ofSeconds(60), 1);
                return null;
            });
            Thread.sleep(500);
        }

        @Override
        public void close() throws Exception {
            loop.stop();
            running.get(10, TimeUnit.SECONDS);
        }
    }

    /** Forwards to the broker, and can simulate losing the network. */
    private static final class BrokerProxy implements AutoCloseable {
        private final URI target;
        private final ServerSocket server;
        private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        private volatile boolean down;

        BrokerProxy(URI target) throws IOException {
            this.target = target;
            this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            daemon(this::accept);
        }

        String uri() throws Exception {
            return new URI(target.getScheme(), target.getUserInfo(), "127.0.0.1",
                    server.getLocalPort(), target.getPath(), null, null).toString();
        }

        void cut() {
            down = true;
            sockets.forEach(BrokerProxy::closeQuietly);
            sockets.clear();
        }

        void restore() {
            down = false;
        }

        private void accept() {
            while (!server.isClosed()) {
                try {
                    Socket client = server.accept();
                    if (down) {
                        closeQuietly(client);
                        continue;
                    }
                    Socket broker = new Socket(target.getHost(), target.getPort());
                    sockets.add(client);
                    sockets.add(broker);
                    daemon(() -> pipe(client, broker));
                    daemon(() -> pipe(broker, client));
                } catch (IOException exception) {
                    // Closed, or the broker refused this connection.
                }
            }
        }

        private static void pipe(Socket from, Socket to) {
            try (InputStream in = from.getInputStream();
                 OutputStream out = to.getOutputStream()) {
                in.transferTo(out);
            } catch (IOException exception) {
                // The connection was cut.
            } finally {
                closeQuietly(from);
                closeQuietly(to);
            }
        }

        private static void daemon(Runnable task) {
            Thread thread = new Thread(task, "broker-proxy");
            thread.setDaemon(true);
            thread.start();
        }

        private static void closeQuietly(Socket socket) {
            try {
                socket.close();
            } catch (IOException exception) {
                // Nothing to do.
            }
        }

        @Override
        public void close() throws IOException {
            server.close();
            cut();
        }
    }

    private static String requireBroker() {
        String uri = System.getenv().getOrDefault(
                "WORKFLOW_RABBITMQ_URI", "amqp://guest:guest@127.0.0.1:5672");
        Assumptions.assumeTrue(brokerReachable(uri), "RabbitMQ not running");
        return uri;
    }

    private static Connection connect(String uri) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(uri);
        return factory.newConnection();
    }

    /**
     * Takes messages without acknowledging until the body matches. The others
     * return to the queue when the connection closes.
     */
    private static GetResponse awaitMessage(
            Channel channel, String queue, byte[] body) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

        while (System.nanoTime() < deadline) {
            GetResponse response = channel.basicGet(queue, false);
            if (response == null) {
                Thread.sleep(50);
            } else if (Arrays.equals(body, response.getBody())) {
                return response;
            }
        }
        return fail("message not found in " + queue);
    }

    private static TaskReadyEvent eventFor(TaskExecutionData task) {
        return new TaskReadyEvent(UUID.randomUUID(), task.id(),
                task.workflowExecutionId(), TRACEPARENT, null);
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
