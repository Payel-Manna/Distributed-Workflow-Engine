package com.workflow.persistence.benchmark;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.execution.TaskHandler;
import com.workflow.core.execution.TaskResult;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.*;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.persistence.service.*;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Scheduling throughput benchmark. Workers are threads in one JVM, each with
 * its own connection pool. Use an otherwise idle database.
 *
 * Args: [totalTasks=1000] [taskMillis=10]
 */
public final class ThroughputBenchmark {

    private static final int TASKS_PER_WORKFLOW = 10;

    public static void main(String[] args) throws Exception {
        int total = args.length > 0 ? Integer.parseInt(args[0]) : 1000;
        long taskMillis = args.length > 1 ? Long.parseLong(args[1]) : 10;

        DatabaseMigrator.migrate();

        System.out.printf("tasks=%d, taskMillis=%d%n", total, taskMillis);
        System.out.println("| Workers x concurrency | Seconds | Tasks/s |"
                + " Queue wait p50 ms | p95 ms |");
        System.out.println("|---|---|---|---|---|");

        for (int[] scenario : new int[][]{{1, 1}, {1, 4}, {4, 2}}) {
            run(scenario[0], scenario[1], total, taskMillis);
        }
    }

    private static void run(
            int workers, int concurrency, int total, long taskMillis)
            throws Exception {
        List<DatabaseConnectionFactory> pools = new ArrayList<>();
        List<UUID> workflowIds = new ArrayList<>();
        List<UUID> workerIds = new ArrayList<>();
        DatabaseConnectionFactory admin = pool(pools);

        try {
            Instant created = submit(admin, total, workflowIds);

            AtomicInteger executed = new AtomicInteger();
            TaskHandler handler = context -> {
                Thread.sleep(taskMillis);
                executed.incrementAndGet();
                return TaskResult.of(Map.of("ok", true));
            };
            Map<String, TaskHandler> handlers = new HashMap<>();
            for (int i = 0; i < TASKS_PER_WORKFLOW; i++) {
                handlers.put("task-" + i, handler);
            }

            List<WorkerExecutionLoop> loops = new ArrayList<>();
            List<Thread> threads = new ArrayList<>();
            long start = System.nanoTime();

            for (int i = 0; i < workers; i++) {
                DatabaseConnectionFactory pool = pool(pools);
                UUID workerId = new WorkerRegistryService(
                        new PostgresWorkerRepository(pool),
                        Duration.ofMinutes(30))
                        .register("bench-" + i, "localhost").id();
                workerIds.add(workerId);

                WorkerExecutionLoop loop = loop(pool, handlers);
                loops.add(loop);
                Thread thread = new Thread(() -> {
                    try {
                        loop.run(workerId, Duration.ofSeconds(60),
                                Duration.ofMillis(20), concurrency);
                    } catch (Exception exception) {
                        exception.printStackTrace();
                    }
                });
                threads.add(thread);
                thread.start();
            }

            while (executed.get() < total) {
                if (threads.stream().noneMatch(Thread::isAlive)) {
                    throw new IllegalStateException("All workers stopped");
                }
                Thread.sleep(10);
            }
            loops.forEach(WorkerExecutionLoop::stop);
            for (Thread thread : threads) {
                thread.join();
            }
            double seconds = (System.nanoTime() - start) / 1e9;

            List<Long> waits = new ArrayList<>();
            var tasks = new PostgresTaskExecutionRepository(admin);
            for (UUID id : workflowIds) {
                for (TaskExecutionData task : tasks.findByWorkflowExecutionId(id)) {
                    if (!"COMPLETED".equals(task.status())) {
                        throw new IllegalStateException(
                                "Task not completed: " + task.status());
                    }
                    waits.add(Duration.between(created, task.startedAt())
                            .toMillis());
                }
            }
            Collections.sort(waits);

            System.out.printf("| %d x %d | %.1f | %.0f | %d | %d |%n",
                    workers, concurrency, seconds, total / seconds,
                    waits.get(waits.size() / 2),
                    waits.get((int) (waits.size() * 0.95)));

        } finally {
            delete(admin, "DELETE FROM workflow_executions WHERE id = ?", workflowIds);
            delete(admin, "DELETE FROM workers WHERE id = ?", workerIds);
            pools.forEach(DatabaseConnectionFactory::close);
        }
    }

    private static DatabaseConnectionFactory pool(
            List<DatabaseConnectionFactory> pools) {
        var pool = new DatabaseConnectionFactory(DatabaseConfig.fromEnvironment());
        pools.add(pool);
        return pool;
    }

    private static Instant submit(
            DatabaseConnectionFactory pool, int total, List<UUID> workflowIds)
            throws Exception {
        var workflows = new PostgresWorkflowExecutionRepository(pool);
        var tasks = new PostgresTaskExecutionRepository(pool);
        var serializer = new WorkflowDefinitionSerializer(new ObjectMapper());
        var service = new WorkflowPersistenceService(pool, workflows, tasks,
                new PostgresTaskDependencyRepository(pool));
        Instant now = Instant.now();

        for (int done = 0; done < total; done += TASKS_PER_WORKFLOW) {
            UUID workflowId = UUID.randomUUID();
            List<TaskDefinition> definitions = new ArrayList<>();
            List<TaskExecutionData> rows = new ArrayList<>();

            for (int i = 0; i < Math.min(TASKS_PER_WORKFLOW, total - done); i++) {
                definitions.add(new TaskDefinition("task-" + i, List.of()));
                rows.add(new TaskExecutionData(UUID.randomUUID(), workflowId,
                        "task-" + i, "READY", null, null, null, "{}", null, 0));
            }

            workflowIds.add(workflowId);
            service.saveWorkflow(
                    new WorkflowExecutionData(workflowId, "benchmark", "CREATED",
                            serializer.serialize(new WorkflowDefinition(
                                    "benchmark", definitions)),
                            now, null, null, 0, 0),
                    rows, List.of());
        }
        return Instant.now();
    }

    private static WorkerExecutionLoop loop(
            DatabaseConnectionFactory pool, Map<String, TaskHandler> handlers) {
        var workflows = new PostgresWorkflowExecutionRepository(pool);
        var tasks = new PostgresTaskExecutionRepository(pool);
        var attempts = new PostgresTaskAttemptRepository(pool);
        var leases = new PostgresWorkerLeaseRepository(pool);
        var mapper = new ObjectMapper();
        var leaseService = new WorkerLeaseService(
                leases, new PostgresWorkerRepository(pool), tasks, pool);

        return new WorkerExecutionLoop(
                new WorkerPollingService(new TaskClaimService(
                        pool, tasks, attempts, leaseService, workflows)),
                new WorkerTaskExecutor(pool, workflows, tasks,
                        new PostgresTaskDependencyRepository(pool), attempts,
                        leases, leaseService,
                        new WorkflowDefinitionSerializer(mapper), mapper,
                        handlers));
    }

    private static void delete(
            DatabaseConnectionFactory pool, String sql, List<UUID> ids)
            throws Exception {
        try (Connection connection = pool.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            for (UUID id : ids) {
                statement.setObject(1, id);
                statement.executeUpdate();
            }
        }
    }
}
