package com.workflow.core.execution;

import com.workflow.core.dag.DAG;
import com.workflow.core.state.TaskStateMachine;
import com.workflow.core.state.TaskStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ExecutionException;

public class WorkflowExecutor {

    private final ExecutorService executorService;
    private final TaskStateMachine taskStateMachine;
    private final WorkflowStateMachine workflowStateMachine;
    private final int maxConcurrentTasks;

    public WorkflowExecutor(
            ExecutorService executorService,
            TaskStateMachine taskStateMachine
    ) {
        this(
                executorService,
                taskStateMachine,
                new WorkflowStateMachine(),
                Integer.MAX_VALUE
        );
    }

    public WorkflowExecutor(
            ExecutorService executorService,
            TaskStateMachine taskStateMachine,
            int maxConcurrentTasks
    ) {
        this(
                executorService,
                taskStateMachine,
                new WorkflowStateMachine(),
                maxConcurrentTasks
        );
    }

    public WorkflowExecutor(
            ExecutorService executorService,
            TaskStateMachine taskStateMachine,
            WorkflowStateMachine workflowStateMachine,
            int maxConcurrentTasks
    ) {
        this.executorService = Objects.requireNonNull(executorService);
        this.taskStateMachine = Objects.requireNonNull(taskStateMachine);
        this.workflowStateMachine =
                Objects.requireNonNull(workflowStateMachine);

        if (maxConcurrentTasks < 1) {
            throw new IllegalArgumentException(
                    "maxConcurrentTasks must be at least 1"
            );
        }

        this.maxConcurrentTasks = maxConcurrentTasks;
    }

    public WorkflowExecutionResult execute(
            String workflowId,
            DAG dag,
            Map<String, TaskHandler> handlers
    ) throws InterruptedException {

        Objects.requireNonNull(workflowId);
        Objects.requireNonNull(dag);
        Objects.requireNonNull(handlers);

        Instant workflowStartedAt = Instant.now();

        WorkflowStatus workflowStatus =
                workflowStateMachine.transition(
                        WorkflowStatus.CREATED,
                        WorkflowStatus.RUNNING
                );

        Map<String, TaskStatus> statuses = new LinkedHashMap<>();
        Map<String, String> failures = new LinkedHashMap<>();
        Map<String, TaskResult> taskResults = new LinkedHashMap<>();

        Map<String, Instant> taskStartedAt = new HashMap<>();
        Map<String, Instant> taskCompletedAt = new HashMap<>();

        Map<String, Integer> remainingDependencies = new HashMap<>();

        Queue<String> readyQueue = new ArrayDeque<>();

        for (String taskId : dag.getTasks().keySet()) {
            statuses.put(taskId, TaskStatus.PENDING);

            int dependencyCount =
                    dag.getDependencies(taskId).size();

            remainingDependencies.put(taskId, dependencyCount);

            if (dependencyCount == 0) {
                statuses.put(
                        taskId,
                        taskStateMachine.transition(
                                TaskStatus.PENDING,
                                TaskStatus.READY
                        )
                );

                readyQueue.add(taskId);
            }
        }

        CompletionService<TaskOutcome> completionService =
                new ExecutorCompletionService<>(executorService);

        List<Future<TaskOutcome>> inFlight = new ArrayList<>();

        AtomicInteger activeHandlers = new AtomicInteger();
        AtomicInteger peakConcurrency = new AtomicInteger();

        int runningTasks = 0;

        try {
            while (!readyQueue.isEmpty() || runningTasks > 0) {

                // Submit tasks only while under the configured limit.
                while (!readyQueue.isEmpty()
                        && runningTasks < maxConcurrentTasks) {

                    String taskId = readyQueue.poll();

                    if (statuses.get(taskId) != TaskStatus.READY) {
                        continue;
                    }

                    TaskHandler handler = handlers.get(taskId);

                    if (handler == null) {
                        statuses.put(
                                taskId,
                                taskStateMachine.transition(
                                        TaskStatus.READY,
                                        TaskStatus.FAILED
                                )
                        );

                        failures.put(
                                taskId,
                                "No handler registered for task"
                        );

                        blockDescendants(
                                taskId, dag, statuses, readyQueue
                        );

                        continue;
                    }

                    Map<String, TaskResult> dependencyResults =
                            new LinkedHashMap<>();

                    for (String dependencyId :
                            dag.getDependencies(taskId)) {

                        TaskResult dependencyResult =
                                taskResults.get(dependencyId);

                        if (dependencyResult == null) {
                            throw new IllegalStateException(
                                    "Missing output from dependency: "
                                            + dependencyId
                            );
                        }

                        dependencyResults.put(
                                dependencyId,
                                dependencyResult
                        );
                    }

                    TaskContext context = new TaskContext(
                            workflowId,
                            taskId,
                            dependencyResults
                    );

                    statuses.put(
                            taskId,
                            taskStateMachine.transition(
                                    TaskStatus.READY,
                                    TaskStatus.RUNNING
                            )
                    );

                    Instant startedAt = Instant.now();
                    taskStartedAt.put(taskId, startedAt);

                    Future<TaskOutcome> future =
                            completionService.submit(() -> {
                                int active =
                                        activeHandlers.incrementAndGet();

                                peakConcurrency.accumulateAndGet(
                                        active,
                                        Math::max
                                );

                                try {
                                    TaskResult result =
                                            Objects.requireNonNull(
                                                    handler.execute(context),
                                                    "Task handler returned null"
                                            );

                                    return new TaskOutcome(
                                            taskId,
                                            result,
                                            null
                                    );

                                } catch (Throwable failure) {
                                    return new TaskOutcome(
                                            taskId,
                                            null,
                                            failure
                                    );

                                } finally {
                                    activeHandlers.decrementAndGet();
                                }
                            });

                    inFlight.add(future);
                    runningTasks++;
                }

                if (runningTasks == 0) {
                    continue;
                }

                Future<TaskOutcome> completedFuture =
                        completionService.take();

                inFlight.remove(completedFuture);

                TaskOutcome outcome;
                try {
                     outcome = completedFuture.get();
                } catch (ExecutionException exception) {
                throw new IllegalStateException(
                "Task execution wrapper failed",
                exception.getCause()
                );
                }

                runningTasks--;

                String taskId = outcome.taskId();
                Instant completedAt = Instant.now();

                taskCompletedAt.put(taskId, completedAt);

                if (outcome.failure() != null) {
                    statuses.put(
                            taskId,
                            taskStateMachine.transition(
                                    TaskStatus.RUNNING,
                                    TaskStatus.FAILED
                            )
                    );

                    failures.put(
                            taskId,
                            outcome.failure().toString()
                    );

                    blockDescendants(
                            taskId, dag, statuses, readyQueue
                    );

                } else {
                    statuses.put(
                            taskId,
                            taskStateMachine.transition(
                                    TaskStatus.RUNNING,
                                    TaskStatus.COMPLETED
                            )
                    );

                    taskResults.put(taskId, outcome.result());

                    for (String dependent :
                            dag.getDependents(taskId)) {

                        if (statuses.get(dependent) != TaskStatus.PENDING) {
                            continue;
                        }

                        int remaining =
                                remainingDependencies.get(dependent) - 1;

                        remainingDependencies.put(dependent, remaining);

                        if (remaining == 0) {
                            statuses.put(
                                    dependent,
                                    taskStateMachine.transition(
                                            TaskStatus.PENDING,
                                            TaskStatus.READY
                                    )
                            );

                            readyQueue.add(dependent);
                        }
                    }
                }
            }

        } catch (InterruptedException exception) {
            for (Future<TaskOutcome> future : inFlight) {
                future.cancel(true);
            }

            Thread.currentThread().interrupt();
            throw exception;
        }

        boolean failed = statuses.values().stream().anyMatch(
                status -> status == TaskStatus.FAILED
                        || status == TaskStatus.BLOCKED
        );

        workflowStatus = workflowStateMachine.transition(
                workflowStatus,
                failed ? WorkflowStatus.FAILED : WorkflowStatus.COMPLETED
        );

        Instant workflowCompletedAt = Instant.now();

        Map<String, TaskExecutionRecord> taskExecutions =
                new LinkedHashMap<>();

        for (Map.Entry<String, TaskStatus> entry :
                statuses.entrySet()) {

            String taskId = entry.getKey();

            Instant startedAt = taskStartedAt.get(taskId);
            Instant completedAt = taskCompletedAt.get(taskId);

            long duration = startedAt == null || completedAt == null
                    ? 0
                    : Duration.between(startedAt, completedAt).toMillis();

            taskExecutions.put(
                    taskId,
                    new TaskExecutionRecord(
                            taskId,
                            entry.getValue(),
                            startedAt,
                            completedAt,
                            duration,
                            taskResults.get(taskId),
                            failures.get(taskId)
                    )
            );
        }

        return new WorkflowExecutionResult(
                workflowId,
                workflowStatus,
                statuses,
                failures,
                taskResults,
                taskExecutions,
                workflowStartedAt,
                workflowCompletedAt,
                peakConcurrency.get()
        );
    }

    private void blockDescendants(
            String failedTaskId,
            DAG dag,
            Map<String, TaskStatus> statuses,
            Queue<String> readyQueue
    ) {
        Queue<String> queue = new ArrayDeque<>(
                dag.getDependents(failedTaskId)
        );

        Set<String> visited = new HashSet<>();

        while (!queue.isEmpty()) {
            String taskId = queue.poll();

            if (!visited.add(taskId)) {
                continue;
            }

            TaskStatus current = statuses.get(taskId);

            if (current == TaskStatus.PENDING
                    || current == TaskStatus.READY) {

                statuses.put(
                        taskId,
                        taskStateMachine.transition(
                                current,
                                TaskStatus.BLOCKED
                        )
                );
            }

            queue.addAll(dag.getDependents(taskId));
        }
    }

    private record TaskOutcome(
            String taskId,
            TaskResult result,
            Throwable failure
    ) {
    }
}