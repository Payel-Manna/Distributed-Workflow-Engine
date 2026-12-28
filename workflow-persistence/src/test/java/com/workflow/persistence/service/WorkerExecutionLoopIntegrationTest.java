
package com.workflow.persistence.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.execution.TaskHandler;
import com.workflow.core.execution.TaskResult;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.mapper.WorkerMapper;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.TaskAttemptRepository;
import com.workflow.persistence.repository.TaskDependencyRepository;
import com.workflow.persistence.repository.TaskExecutionRepository;
import com.workflow.persistence.repository.WorkflowExecutionRepository;
import com.workflow.persistence.repository.WorkerLeaseRepository;
import com.workflow.persistence.repository.WorkerRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerLeaseRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkerRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.worker.model.Worker;
import com.workflow.worker.model.WorkerStatus;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionLoopIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;

    private WorkflowExecutionRepository workflowRepository;
    private TaskExecutionRepository taskRepository;
    private TaskDependencyRepository dependencyRepository;
    private TaskAttemptRepository attemptRepository;
    private WorkerLeaseRepository leaseRepository;
    private WorkerRepository workerRepository;

    private WorkerRegistryService registryService;
    private WorkerExecutionLoop executionLoop;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private final Set<UUID> createdWorkflowIds =
            ConcurrentHashMap.newKeySet();

    private final Set<UUID> createdWorkerIds =
            ConcurrentHashMap.newKeySet();

    private static final Duration LEASE_DURATION =
            Duration.ofSeconds(30);

    @BeforeEach
    void setUp() throws SQLException {

        DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        dependencyRepository =
                new PostgresTaskDependencyRepository(connectionFactory);

        attemptRepository =
                new PostgresTaskAttemptRepository(connectionFactory);

        leaseRepository =
                new PostgresWorkerLeaseRepository(connectionFactory);

        workerRepository =
                new PostgresWorkerRepository(connectionFactory);

        registryService = new WorkerRegistryService(
                workerRepository,
                Duration.ofSeconds(30)
        );
    }

   @AfterEach
void cleanUp() throws Exception {
    try {
        IntegrationTestCleanup.deleteFixtures(
                connectionFactory,
                createdWorkflowIds,
                createdWorkerIds
        );
    } finally {
        if (connectionFactory != null) {
            connectionFactory.close();
        }
    }
}

    @Test
    void shouldReturnFalseWhenNoTaskIsAvailable()
            throws SQLException {

        Instant now = now();

        Fixture fixture = createFixture(
                List.of("task-1"),
                "PENDING",
                now
        );

        createExecutionLoop(Map.of());

        boolean executed = executionLoop.runOnce(
                fixture.workerId(),
                LEASE_DURATION,
                fixture.workflowExecutionId()
        );

        assertFalse(executed);

        TaskExecutionData task =
                taskRepository.findByWorkflowExecutionId(
                        fixture.workflowExecutionId()
                ).get(0);

        assertEquals("PENDING", task.status());

        assertTrue(
                attemptRepository.findByTaskExecutionId(task.id()).isEmpty()
        );
    }

    @Test
    void shouldExecuteAvailableTask() throws SQLException {

        Instant now = now();

        Fixture fixture = createFixture(
                List.of("task-1"),
                now
        );

        List<TaskExecutionData> beforeClaim =
                taskRepository.findByWorkflowExecutionId(
                        fixture.workflowExecutionId()
                );

        assertEquals(1, beforeClaim.size());
        assertEquals("READY", beforeClaim.get(0).status());

        var worker = workerRepository.findById(fixture.workerId())
                .orElseThrow();

        assertEquals("ACTIVE", worker.status());

        createExecutionLoop(
                Map.of(
                        "task-1",
                        context -> TaskResult.of(
                                Map.of("result", "success")
                        )
                )
        );

        boolean executed = executionLoop.runOnce(
                fixture.workerId(),
                LEASE_DURATION,
                fixture.workflowExecutionId()
        );

        assertTrue(executed);

        TaskExecutionData persistedTask =
                taskRepository.findByWorkflowExecutionId(
                        fixture.workflowExecutionId()
                ).stream()
                        .filter(task -> task.taskId().equals("task-1"))
                        .findFirst()
                        .orElseThrow();

        assertEquals("COMPLETED", persistedTask.status());

        assertEquals(
                1,
                attemptRepository.findByTaskExecutionId(
                        persistedTask.id()
                ).size()
        );
    }

    @Test
    void shouldExecuteMultipleTasksAcrossPollingCycles()
            throws SQLException {

        Instant now = now();

        Fixture fixture = createFixture(
                List.of("task-1", "task-2"),
                now
        );

        createExecutionLoop(
                Map.of(
                        "task-1",
                        context -> TaskResult.of(
                                Map.of("task", "one")
                        ),
                        "task-2",
                        context -> TaskResult.of(
                                Map.of("task", "two")
                        )
                )
        );

        boolean firstExecution = executionLoop.runOnce(
                fixture.workerId(),
                LEASE_DURATION
        );

        boolean secondExecution = executionLoop.runOnce(
                fixture.workerId(),
                LEASE_DURATION
        );

        boolean thirdExecution = executionLoop.runOnce(
                fixture.workerId(),
                LEASE_DURATION
        );

        WorkflowExecutionData completedWorkflow =
                workflowRepository.findById(
                        fixture.workflowExecutionId()
                ).orElseThrow();

        assertEquals(
                1,
                completedWorkflow.maxObservedConcurrency(),
                "Sequential execution should have maximum concurrency of 1"
        );

        assertTrue(firstExecution);
        assertTrue(secondExecution);
        assertFalse(thirdExecution);

        List<TaskExecutionData> tasks =
                taskRepository.findByWorkflowExecutionId(
                        fixture.workflowExecutionId()
                );

        assertEquals(2, tasks.size());

        assertTrue(
                tasks.stream().allMatch(
                        task -> "COMPLETED".equals(task.status())
                )
        );

        int totalAttempts = 0;

        for (TaskExecutionData task : tasks) {
            totalAttempts += attemptRepository
                    .findByTaskExecutionId(task.id())
                    .size();
        }

        assertEquals(2, totalAttempts);
    }

    @Test
    void shouldFinishCurrentTaskBeforeGracefulShutdown()
            throws Exception {

        Instant now = now();

        Fixture fixture = createFixture(
                List.of("task-1"),
                now
        );

        CountDownLatch taskStarted = new CountDownLatch(1);
        CountDownLatch allowTaskToFinish = new CountDownLatch(1);

        createExecutionLoop(
                Map.of(
                        "task-1",
                        context -> {
                            taskStarted.countDown();

                            if (!allowTaskToFinish.await(
                                    10,
                                    TimeUnit.SECONDS
                            )) {
                                throw new IllegalStateException(
                                        "Timed out waiting for task release"
                                );
                            }

                            return TaskResult.of(
                                    Map.of("result", "completed")
                            );
                        }
                )
        );

        WorkerRuntime runtime = new WorkerRuntime(
                registryService,
                executionLoop,
                "runtime-test-worker",
                "localhost",
                Duration.ofMillis(100)
        );

        AtomicReference<Throwable> runtimeFailure =
                new AtomicReference<>();

        Thread runtimeThread = new Thread(() -> {
            try {
                runtime.run(
                        LEASE_DURATION,
                        Duration.ofMillis(20)
                );
            } catch (Throwable exception) {
                runtimeFailure.set(exception);
            }
        });

        runtimeThread.start();

        try {
            assertTrue(
                    taskStarted.await(5, TimeUnit.SECONDS),
                    "Worker should start executing the task"
            );

            UUID runtimeWorkerId = runtime.getWorkerId();

            assertNotNull(runtimeWorkerId);
            createdWorkerIds.add(runtimeWorkerId);

            runtime.stop();

            allowTaskToFinish.countDown();

            runtimeThread.join(10_000);

            assertFalse(
                    runtimeThread.isAlive(),
                    "Runtime should terminate after the current task finishes"
            );

            assertNull(
                    runtimeFailure.get(),
                    "Runtime should shut down without errors"
            );

            TaskExecutionData persistedTask =
                    taskRepository.findByWorkflowExecutionId(
                            fixture.workflowExecutionId()
                    ).stream()
                            .filter(task -> task.taskId().equals("task-1"))
                            .findFirst()
                            .orElseThrow();

            assertEquals("COMPLETED", persistedTask.status());

            assertEquals(
                    WorkerStatus.STOPPED,
                    registryService.findById(runtimeWorkerId)
                            .orElseThrow()
                            .status()
            );

        } finally {
            allowTaskToFinish.countDown();

            runtime.stop();
            runtimeThread.join(10_000);

            UUID runtimeWorkerId = runtime.getWorkerId();

            if (runtimeWorkerId != null) {
                createdWorkerIds.add(runtimeWorkerId);
            }
        }
    }

    @Test
    void shouldAllowTwoWorkersToExecuteDifferentTasksConcurrently()
            throws Exception {

        Instant now = now();

        Fixture fixture = createFixture(
                List.of("task-1", "task-2"),
                now
        );

        Worker secondWorker = registryService.register(
                "concurrent-worker-" + UUID.randomUUID(),
                "localhost"
        );

        createdWorkerIds.add(secondWorker.id());

        CountDownLatch tasksStarted = new CountDownLatch(2);
        CountDownLatch releaseTasks = new CountDownLatch(1);

        Map<String, TaskHandler> handlers = Map.of(
                "task-1",
                context -> executeBlockedTask(
                        tasksStarted,
                        releaseTasks,
                        "task-1"
                ),
                "task-2",
                context -> executeBlockedTask(
                        tasksStarted,
                        releaseTasks,
                        "task-2"
                )
        );

        createExecutionLoop(handlers);
        WorkerExecutionLoop firstLoop = executionLoop;

        createExecutionLoop(handlers);
        WorkerExecutionLoop secondLoop = executionLoop;

        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            Future<Boolean> firstExecution = executor.submit(
                    () -> firstLoop.runOnce(
                            fixture.workerId(),
                            LEASE_DURATION
                    )
            );

            Future<Boolean> secondExecution = executor.submit(
                    () -> secondLoop.runOnce(
                            secondWorker.id(),
                            LEASE_DURATION
                    )
            );

            assertTrue(
                    tasksStarted.await(10, TimeUnit.SECONDS),
                    "Both workers should start executing separate tasks"
            );

            List<TaskExecutionData> runningTasks =
                    taskRepository.findByWorkflowExecutionId(
                            fixture.workflowExecutionId()
                    ).stream()
                            .filter(task -> "RUNNING".equals(task.status()))
                            .toList();

            assertEquals(
                    2,
                    runningTasks.size(),
                    "Both tasks should be running concurrently"
            );

            WorkflowExecutionData runningWorkflow =
                    workflowRepository.findById(
                            fixture.workflowExecutionId()
                    ).orElseThrow();

            assertEquals(
                    2,
                    runningWorkflow.maxObservedConcurrency(),
                    "Maximum concurrency should be 2 while both tasks are running"
            );

            Set<String> assignedWorkers = new HashSet<>();

            for (TaskExecutionData task : runningTasks) {
                var attempts = attemptRepository.findByTaskExecutionId(
                        task.id()
                );

                assertEquals(1, attempts.size());

                assignedWorkers.add(attempts.get(0).workerId());
            }

            assertEquals(
                    2,
                    assignedWorkers.size(),
                    "Different workers must own different tasks"
            );

            releaseTasks.countDown();

            assertTrue(firstExecution.get(10, TimeUnit.SECONDS));
            assertTrue(secondExecution.get(10, TimeUnit.SECONDS));

            List<TaskExecutionData> completedTasks =
                    taskRepository.findByWorkflowExecutionId(
                            fixture.workflowExecutionId()
                    );

            assertEquals(2, completedTasks.size());

            assertTrue(
                    completedTasks.stream().allMatch(
                            task -> "COMPLETED".equals(task.status())
                    )
            );

            WorkflowExecutionData completedWorkflow =
                    workflowRepository.findById(
                            fixture.workflowExecutionId()
                    ).orElseThrow();

            assertEquals(
                    2,
                    completedWorkflow.maxObservedConcurrency(),
                    "Maximum concurrency must remain 2 after tasks complete"
            );

        } finally {
            releaseTasks.countDown();

            executor.shutdownNow();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private TaskResult executeBlockedTask(
            CountDownLatch tasksStarted,
            CountDownLatch releaseTasks,
            String taskName
    ) throws Exception {

        tasksStarted.countDown();

        if (!releaseTasks.await(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException(
                    "Timed out waiting to release " + taskName
            );
        }

        return TaskResult.of(
                Map.of("result", taskName + "-completed")
        );
    }

    @Test
    void shouldDistributeTasksAcrossMultipleWorkersWithoutDuplicates()
            throws Exception {

        Instant now = now();

        List<String> taskIds = java.util.stream.IntStream.range(0, 24)
                .mapToObj(i -> "task-" + i)
                .toList();

        Fixture fixture = createFixture(taskIds, now);

        Map<String, AtomicInteger> executionCounts =
                new ConcurrentHashMap<>();

        Map<String, TaskHandler> handlers = new ConcurrentHashMap<>();

        for (String taskId : taskIds) {
            handlers.put(taskId, context -> {
                executionCounts.computeIfAbsent(
                        taskId,
                        ignored -> new AtomicInteger()
                ).incrementAndGet();

                Thread.sleep(10);

                return TaskResult.of(Map.of("result", taskId));
            });
        }

        createExecutionLoop(handlers);
        WorkerExecutionLoop workerA = executionLoop;

        createExecutionLoop(handlers);
        WorkerExecutionLoop workerB = executionLoop;

        WorkerRegistryService registry = new WorkerRegistryService(
                workerRepository,
                Duration.ofSeconds(30)
        );

        Worker workerBRecord = registry.register(
                "multi-worker-b-" + UUID.randomUUID(),
                "localhost"
        );

        createdWorkerIds.add(workerBRecord.id());

        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            Future<Integer> workerAResult = executor.submit(
                    () -> drainQueue(
                            workerA,
                            fixture.workflowExecutionId(),
                            fixture.workerId()
                    )
            );

            Future<Integer> workerBResult = executor.submit(
                    () -> drainQueue(
                            workerB,
                            fixture.workflowExecutionId(),
                            workerBRecord.id()
                    )
            );

            int totalExecuted =
                    workerAResult.get(30, TimeUnit.SECONDS)
                            + workerBResult.get(30, TimeUnit.SECONDS);

            assertEquals(taskIds.size(), totalExecuted);

            assertEquals(taskIds.size(), executionCounts.size());

            assertTrue(
                    executionCounts.values().stream()
                            .allMatch(count -> count.get() == 1),
                    "Every task must execute exactly once"
            );

            List<TaskExecutionData> persistedTasks =
                    taskRepository.findByWorkflowExecutionId(
                            fixture.workflowExecutionId()
                    );

            assertEquals(taskIds.size(), persistedTasks.size());

            assertTrue(
                    persistedTasks.stream()
                            .allMatch(task ->
                                    "COMPLETED".equals(task.status())
                            ),
                    "Every task must be completed"
            );

            for (TaskExecutionData task : persistedTasks) {
                assertEquals(
                        1,
                        attemptRepository.findByTaskExecutionId(task.id())
                                .size(),
                        "Each task must have exactly one attempt"
                );
            }

        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldContinueProcessingWhenOneTaskFails()
            throws Exception {

        Instant now = now();

        List<String> taskIds = List.of(
                "task-1",
                "task-2",
                "task-3",
                "task-4"
        );

        Fixture fixture = createFixture(taskIds, now);

        Map<String, AtomicInteger> executions =
                new ConcurrentHashMap<>();

        Map<String, TaskHandler> handlers = new ConcurrentHashMap<>();

        for (String taskId : taskIds) {
            handlers.put(taskId, context -> {
                executions.computeIfAbsent(
                        taskId,
                        ignored -> new AtomicInteger()
                ).incrementAndGet();

                if (taskId.equals("task-1")) {
                    throw new IllegalStateException(
                            "Simulated task failure"
                    );
                }

                return TaskResult.of(Map.of("result", taskId));
            });
        }

        createExecutionLoop(handlers);
        WorkerExecutionLoop workerA = executionLoop;

        createExecutionLoop(handlers);
        WorkerExecutionLoop workerB = executionLoop;

        WorkerRegistryService registry = new WorkerRegistryService(
                workerRepository,
                Duration.ofSeconds(30)
        );

        Worker workerBRecord = registry.register(
                "failure-isolation-" + UUID.randomUUID(),
                "localhost"
        );

        createdWorkerIds.add(workerBRecord.id());

        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            Future<Integer> first = executor.submit(
                    () -> drainQueue(
                            workerA,
                            fixture.workflowExecutionId(),
                            fixture.workerId()
                    )
            );

            Future<Integer> second = executor.submit(
                    () -> drainQueue(
                            workerB,
                            fixture.workflowExecutionId(),
                            workerBRecord.id()
                    )
            );

            first.get(30, TimeUnit.SECONDS);
            second.get(30, TimeUnit.SECONDS);

            List<TaskExecutionData> persisted =
                    taskRepository.findByWorkflowExecutionId(
                            fixture.workflowExecutionId()
                    );

            assertEquals(4, persisted.size());

            assertEquals(
                    1,
                    executions.get("task-1").get()
            );

            assertTrue(
                    persisted.stream().anyMatch(
                            task -> task.taskId().equals("task-1")
                                    && "FAILED".equals(task.status())
                    )
            );

            assertEquals(
                    3,
                    persisted.stream()
                            .filter(task ->
                                    "COMPLETED".equals(task.status()))
                            .count()
            );

        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldProcessLargeQueueWithFourConcurrentWorkers()
            throws Exception {

        Instant now = now();

        List<String> taskIds = java.util.stream.IntStream.range(0, 100)
                .mapToObj(i -> "stress-task-" + i)
                .toList();

        Fixture fixture = createFixture(taskIds, now);

        Map<String, AtomicInteger> executions =
                new ConcurrentHashMap<>();

        Map<String, TaskHandler> handlers = new ConcurrentHashMap<>();

        for (String taskId : taskIds) {
            handlers.put(taskId, context -> {
                executions.computeIfAbsent(
                        taskId,
                        ignored -> new AtomicInteger()
                ).incrementAndGet();

                return TaskResult.of(Map.of("result", taskId));
            });
        }

        WorkerRegistryService registry = new WorkerRegistryService(
                workerRepository,
                Duration.ofSeconds(30)
        );

        List<Worker> workers = new ArrayList<>();

        workers.add(
                registry.findById(fixture.workerId()).orElseThrow()
        );

        for (int i = 1; i < 4; i++) {
            Worker worker = registry.register(
                    "stress-worker-" + i + "-" + UUID.randomUUID(),
                    "localhost"
            );

            workers.add(worker);
            createdWorkerIds.add(worker.id());
        }

        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            List<Future<Integer>> futures = new ArrayList<>();

            for (Worker worker : workers) {
                createExecutionLoop(handlers);

                WorkerExecutionLoop loop = executionLoop;

                futures.add(executor.submit(
                        () -> drainQueue(
                                loop,
                                fixture.workflowExecutionId(),
                                worker.id()
                        )
                ));
            }

            int totalExecuted = 0;

            for (Future<Integer> future : futures) {
                totalExecuted += future.get(60, TimeUnit.SECONDS);
            }

            assertEquals(100, totalExecuted);
            assertEquals(100, executions.size());

            assertTrue(
                    executions.values().stream()
                            .allMatch(count -> count.get() == 1)
            );

            List<TaskExecutionData> persisted =
                    taskRepository.findByWorkflowExecutionId(
                            fixture.workflowExecutionId()
                    );

            assertEquals(100, persisted.size());

            assertTrue(
                    persisted.stream().allMatch(
                            task -> "COMPLETED".equals(task.status())
                    )
            );

        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldBlockDependentTasksWhenPrerequisiteFails()
            throws Exception {

        Instant now = now();

        UUID workflowExecutionId = UUID.randomUUID();

        WorkflowDefinition definition = new WorkflowDefinition(
                "failure-propagation-test",
                List.of(
                        new TaskDefinition("task-a", List.of()),
                        new TaskDefinition("task-b", List.of("task-a")),
                        new TaskDefinition("task-c", List.of())
                )
        );

        String definitionJson =
                new WorkflowDefinitionSerializer(objectMapper)
                        .serialize(definition);

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        definition.workflowId(),
                        "RUNNING",
                        definitionJson,
                        now,
                        now,
                        null,
                        0,
                        0
                );

        workflowRepository.save(workflow);
        createdWorkflowIds.add(workflowExecutionId);

        TaskExecutionData taskA = new TaskExecutionData(
                UUID.randomUUID(),
                workflowExecutionId,
                "task-a",
                "READY",
                null,
                null,
                null,
                "{}",
                null,
                0,
                null
        );

        TaskExecutionData taskB = new TaskExecutionData(
                UUID.randomUUID(),
                workflowExecutionId,
                "task-b",
                "PENDING",
                null,
                null,
                null,
                "{}",
                null,
                0,
                null
        );

        TaskExecutionData taskC = new TaskExecutionData(
                UUID.randomUUID(),
                workflowExecutionId,
                "task-c",
                "READY",
                null,
                null,
                null,
                "{}",
                null,
                0,
                null
        );

        taskRepository.save(taskA);
        taskRepository.save(taskB);
        taskRepository.save(taskC);

        try (var connection = connectionFactory.getConnection();
             var statement = connection.prepareStatement("""
                     INSERT INTO task_dependencies (
                         workflow_execution_id,
                         task_id,
                         depends_on_task_id
                     )
                     VALUES (?, ?, ?)
                     """)) {

            statement.setObject(1, workflowExecutionId);
            statement.setString(2, "task-b");
            statement.setString(3, "task-a");

            statement.executeUpdate();
        }

        Map<String, AtomicInteger> executions =
                new ConcurrentHashMap<>();

        Map<String, TaskHandler> handlers = Map.of(
                "task-a",
                context -> {
                    executions.computeIfAbsent(
                            "task-a",
                            ignored -> new AtomicInteger()
                    ).incrementAndGet();

                    throw new IllegalStateException(
                            "Simulated prerequisite failure"
                    );
                },

                "task-b",
                context -> {
                    executions.computeIfAbsent(
                            "task-b",
                            ignored -> new AtomicInteger()
                    ).incrementAndGet();

                    return TaskResult.of(
                            Map.of("result", "should-not-execute")
                    );
                },

                "task-c",
                context -> {
                    executions.computeIfAbsent(
                            "task-c",
                            ignored -> new AtomicInteger()
                    ).incrementAndGet();

                    return TaskResult.of(
                            Map.of("result", "independent-task-completed")
                    );
                }
        );

        createExecutionLoop(handlers);
        WorkerExecutionLoop workerA = executionLoop;

        Worker secondWorker = registryService.register(
                "failure-propagation-worker-" + UUID.randomUUID(),
                "localhost"
        );

        createdWorkerIds.add(secondWorker.id());

        createExecutionLoop(handlers);
        WorkerExecutionLoop workerB = executionLoop;

        ExecutorService executor = Executors.newFixedThreadPool(2);

        UUID firstWorkerId = registryService.register(
                "failure-propagation-first-" + UUID.randomUUID(),
                "localhost"
        ).id();

        createdWorkerIds.add(firstWorkerId);

        try {
            Future<Integer> first = executor.submit(
                    () -> drainQueue(
                            workerA,
                            workflowExecutionId,
                            firstWorkerId
                    )
            );

            Future<Integer> second = executor.submit(
                    () -> drainQueue(
                            workerB,
                            workflowExecutionId,
                            secondWorker.id()
                    )
            );

            first.get(30, TimeUnit.SECONDS);
            second.get(30, TimeUnit.SECONDS);

            List<TaskExecutionData> persisted =
                    taskRepository.findByWorkflowExecutionId(
                            workflowExecutionId
                    );

            assertEquals(3, persisted.size());

            TaskExecutionData persistedA = persisted.stream()
                    .filter(task -> task.taskId().equals("task-a"))
                    .findFirst()
                    .orElseThrow();

            TaskExecutionData persistedB = persisted.stream()
                    .filter(task -> task.taskId().equals("task-b"))
                    .findFirst()
                    .orElseThrow();

            TaskExecutionData persistedC = persisted.stream()
                    .filter(task -> task.taskId().equals("task-c"))
                    .findFirst()
                    .orElseThrow();

            assertEquals("FAILED", persistedA.status());
            assertEquals("BLOCKED", persistedB.status());
            assertEquals("COMPLETED", persistedC.status());

            assertEquals(1, executions.get("task-a").get());

            assertFalse(
                    executions.containsKey("task-b"),
                    "A dependent task must not execute after its prerequisite fails"
            );

            assertEquals(1, executions.get("task-c").get());

            assertEquals(
                    1,
                    attemptRepository.findByTaskExecutionId(persistedA.id())
                            .size()
            );

            assertTrue(
                    attemptRepository.findByTaskExecutionId(persistedB.id())
                            .isEmpty(),
                    "A blocked task must not have an execution attempt"
            );

            assertEquals(
                    1,
                    attemptRepository.findByTaskExecutionId(persistedC.id())
                            .size()
            );

            WorkflowExecutionData finalWorkflow =
                    workflowRepository.findById(workflowExecutionId)
                            .orElseThrow();

            assertEquals("FAILED", finalWorkflow.status());

        } finally {
            executor.shutdownNow();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldCancelRunningTaskCooperativelyAndFinalizeWorkflow()
            throws Exception {

        Instant now = now();

        Fixture fixture = createFixture(
                List.of("task-1", "task-2"),
                now
        );

        try (var connection = connectionFactory.getConnection();
             var statement = connection.prepareStatement("""
                     UPDATE task_executions
                     SET status = 'PENDING'
                     WHERE workflow_execution_id = ?
                       AND task_id = 'task-2'
                     """)) {

            statement.setObject(1, fixture.workflowExecutionId());

            assertEquals(
                    1,
                    statement.executeUpdate(),
                    "Exactly one task should be changed to PENDING"
            );
        }

        CountDownLatch taskStarted = new CountDownLatch(1);
        AtomicInteger taskExecutions = new AtomicInteger();
        CountDownLatch cancellationObserved = new CountDownLatch(1);

        Map<String, TaskHandler> handlers = Map.of(
                "task-1",
                context -> {
                    taskExecutions.incrementAndGet();
                    taskStarted.countDown();

                    while (true) {
                        if (context.isCancellationRequested()) {
                            cancellationObserved.countDown();
                            context.throwIfCancellationRequested();
                        }

                        Thread.sleep(10);
                    }
                },

                "task-2",
                context -> {
                    taskExecutions.incrementAndGet();

                    return TaskResult.of(
                            Map.of("result", "should-not-execute")
                    );
                }
        );

        createExecutionLoop(handlers);

        WorkerExecutionLoop loop = executionLoop;

        WorkflowCancellationService cancellationService =
                new WorkflowCancellationService(
                        connectionFactory,
                        workflowRepository,
                        taskRepository
                );

        ExecutorService executor = Executors.newSingleThreadExecutor();

        try {
            Future<Boolean> execution = executor.submit(
                    () -> loop.runOnce(
                            fixture.workerId(),
                            LEASE_DURATION,
                            fixture.workflowExecutionId()
                    )
            );

            assertTrue(
                    taskStarted.await(5, TimeUnit.SECONDS),
                    "The worker should start task-1"
            );

            List<TaskExecutionData> beforeCancellation =
                    taskRepository.findByWorkflowExecutionId(
                            fixture.workflowExecutionId()
                    );

            TaskExecutionData runningTask = beforeCancellation.stream()
                    .filter(task -> task.taskId().equals("task-1"))
                    .findFirst()
                    .orElseThrow();

            assertEquals("RUNNING", runningTask.status());

            WorkflowCancellationService.CancellationResult cancellationResult =
                    cancellationService.cancel(
                            fixture.workflowExecutionId()
                    );

            assertEquals("CANCELLING", cancellationResult.status());

            assertTrue(
                    cancellationObserved.await(5, TimeUnit.SECONDS),
                    "The running handler never received the cancellation signal"
            );

            assertTrue(
                    execution.get(10, TimeUnit.SECONDS),
                    "The worker received cancellation but did not finish processing"
            );

            List<TaskExecutionData> finalTasks =
                    taskRepository.findByWorkflowExecutionId(
                            fixture.workflowExecutionId()
                    );

            TaskExecutionData task1 = finalTasks.stream()
                    .filter(task -> task.taskId().equals("task-1"))
                    .findFirst()
                    .orElseThrow();

            TaskExecutionData task2 = finalTasks.stream()
                    .filter(task -> task.taskId().equals("task-2"))
                    .findFirst()
                    .orElseThrow();

            assertEquals("CANCELLED", task1.status());
            assertEquals("CANCELLED", task2.status());

            assertEquals(
                    1,
                    taskExecutions.get(),
                    "Only the already-running task should execute"
            );

            var attempts =
                    attemptRepository.findByTaskExecutionId(task1.id());

            assertEquals(1, attempts.size());
            assertEquals("CANCELLED", attempts.get(0).status());

            WorkflowExecutionData finalWorkflow =
                    workflowRepository.findById(
                            fixture.workflowExecutionId()
                    ).orElseThrow();

            assertEquals("CANCELLED", finalWorkflow.status());
            assertNotNull(finalWorkflow.completedAt());

        } finally {
            executor.shutdownNow();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private void createExecutionLoop(
            Map<String, TaskHandler> handlers
    ) {

        WorkerLeaseService workerLeaseService = new WorkerLeaseService(
                leaseRepository,
                workerRepository,
                taskRepository,
                connectionFactory
        );

        TaskClaimService claimService = new TaskClaimService(
                connectionFactory,
                taskRepository,
                attemptRepository,
                workerLeaseService,
                workflowRepository
        );

        WorkerPollingService pollingService =
                new WorkerPollingService(claimService);

        WorkerTaskExecutor taskExecutor = new WorkerTaskExecutor(
                connectionFactory,
                workflowRepository,
                taskRepository,
                dependencyRepository,
                attemptRepository,
                leaseRepository,
                workerLeaseService,
                new WorkflowDefinitionSerializer(objectMapper),
                objectMapper,
                handlers
        );

        executionLoop = new WorkerExecutionLoop(
                pollingService,
                taskExecutor
        );
    }

    /**
     * Convenience overload: normal test tasks are READY by default.
     */
    private Fixture createFixture(
            List<String> taskIds,
            Instant now
    ) throws SQLException {

        return createFixture(taskIds, "READY", now);
    }

    /**
     * Creates a workflow and tasks using the requested initial task status.
     */
    private Fixture createFixture(
            List<String> taskIds,
            String taskStatus,
            Instant now
    ) throws SQLException {

        UUID workflowExecutionId = UUID.randomUUID();

        WorkflowDefinition definition = new WorkflowDefinition(
                "worker-loop-test-workflow",
                taskIds.stream()
                        .map(taskId ->
                                new TaskDefinition(taskId, List.of())
                        )
                        .toList()
        );

        String definitionJson =
                new WorkflowDefinitionSerializer(objectMapper)
                        .serialize(definition);

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        definition.workflowId(),
                        "RUNNING",
                        definitionJson,
                        now,
                        now,
                        null,
                        0,
                        0
                );

        workflowRepository.save(workflow);

        createdWorkflowIds.add(workflowExecutionId);

        for (String taskId : taskIds) {

            TaskExecutionData task = new TaskExecutionData(
                    UUID.randomUUID(),
                    workflowExecutionId,
                    taskId,
                    taskStatus,
                    null,
                    null,
                    null,
                    "{}",
                    null,
                    0,
                    null
            );

            taskRepository.save(task);
        }

        Worker worker = Worker.register(
                "loop-test-worker-" + UUID.randomUUID(),
                "localhost",
                now
        );

        workerRepository.save(WorkerMapper.toData(worker));

        createdWorkerIds.add(worker.id());

        return new Fixture(
                workflowExecutionId,
                worker.id()
        );
    }

    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    private record Fixture(
            UUID workflowExecutionId,
            UUID workerId
    ) {}

    /**
     * Executes tasks until the workflow reaches a terminal state.
     *
     * Each worker repeatedly claims one task at a time. When no task is
     * immediately available, it checks persisted workflow state because
     * another worker may still be executing a claimed task.
     *
     * On timeout, reports task status counts and all non-terminal tasks.
     */
    private int drainQueue(
            WorkerExecutionLoop loop,
            UUID workflowExecutionId,
            UUID workerId
    ) throws Exception {

        int executed = 0;

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(30);

        Set<String> terminalStatuses = Set.of(
                "COMPLETED",
                "FAILED",
                "BLOCKED",
                "CANCELLED"
        );

        while (System.nanoTime() < deadline) {

            boolean taskExecuted = loop.runOnce(
                    workerId,
                    LEASE_DURATION,
                    workflowExecutionId
            );

            if (taskExecuted) {
                executed++;
                continue;
            }

            List<TaskExecutionData> remainingTasks =
                    taskRepository.findByWorkflowExecutionId(
                            workflowExecutionId
                    );

            boolean allTerminal = remainingTasks.stream()
                    .allMatch(task ->
                            terminalStatuses.contains(task.status())
                    );

            if (allTerminal) {
                return executed;
            }

            // Another worker may still be executing a claimed task.
            Thread.sleep(10);
        }

        List<TaskExecutionData> remainingTasks =
                taskRepository.findByWorkflowExecutionId(
                        workflowExecutionId
                );

        Map<String, Long> statusCounts = remainingTasks.stream()
                .collect(Collectors.groupingBy(
                        TaskExecutionData::status,
                        Collectors.counting()
                ));

        String nonTerminalTasks = remainingTasks.stream()
                .filter(task ->
                        !terminalStatuses.contains(task.status())
                )
                .map(task -> String.format(
                        "%s: status=%s, retryAt=%s, version=%d",
                        task.taskId(),
                        task.status(),
                        task.nextRetryAt(),
                        task.version()
                ))
                .collect(Collectors.joining("\n"));

        throw new AssertionError(
                "Timed out waiting for workflow tasks to become terminal."
                        + "\nWorkflow ID: " + workflowExecutionId
                        + "\nWorker ID: " + workerId
                        + "\nExecuted by this worker: " + executed
                        + "\nStatus counts: " + statusCounts
                        + "\nNon-terminal tasks:\n" + nonTerminalTasks
        );
    }
}
