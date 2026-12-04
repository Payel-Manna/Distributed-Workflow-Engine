package com.workflow.core.execution;

import com.workflow.core.dag.DAG;
import com.workflow.core.state.TaskStateMachine;
import com.workflow.core.state.TaskStatus;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

public class WorkflowExecutor {

    private final ExecutorService executorService;
    private final TaskStateMachine stateMachine;

    public WorkflowExecutor(
            ExecutorService executorService,
            TaskStateMachine stateMachine
    ) {
        this.executorService = Objects.requireNonNull(executorService);
        this.stateMachine = Objects.requireNonNull(stateMachine);
    }

    public WorkflowExecutionResult execute(
            String workflowId,
            DAG dag,
            Map<String, TaskHandler> handlers
    ) throws InterruptedException {

        Objects.requireNonNull(workflowId);
        Objects.requireNonNull(dag);
        Objects.requireNonNull(handlers);

        Map<String, TaskStatus> statuses = new LinkedHashMap<>();
        Map<String, String> failures = new LinkedHashMap<>();
        Map<String, TaskResult> taskResults = new LinkedHashMap<>();

        Map<String, Integer> remainingDependencies = new HashMap<>();
        Queue<String> readyQueue = new ArrayDeque<>();

        // Initialize tasks and identify root tasks.
        dag.getTasks().keySet().forEach(taskId -> {
            statuses.put(taskId, TaskStatus.PENDING);

            int dependencyCount =
                    dag.getDependencies(taskId).size();

            remainingDependencies.put(taskId, dependencyCount);

            if (dependencyCount == 0) {
                statuses.put(
                        taskId,
                        stateMachine.transition(
                                TaskStatus.PENDING,
                                TaskStatus.READY
                        )
                );

                readyQueue.add(taskId);
            }
        });

        CompletionService<TaskOutcome> completionService =
                new ExecutorCompletionService<>(executorService);

        int runningTasks = 0;

        while (!readyQueue.isEmpty() || runningTasks > 0) {

            // Submit all currently ready tasks.
            while (!readyQueue.isEmpty()) {
                String taskId = readyQueue.poll();

                if (statuses.get(taskId) != TaskStatus.READY) {
                    continue;
                }

                TaskHandler handler = handlers.get(taskId);

                if (handler == null) {
                    statuses.put(
                            taskId,
                            stateMachine.transition(
                                    TaskStatus.READY,
                                    TaskStatus.FAILED
                            )
                    );

                    failures.put(
                            taskId,
                            "No handler registered for task"
                    );

                    blockDescendants(
                            taskId,
                            dag,
                            statuses,
                            readyQueue
                    );

                    continue;
                }

                // Build context from completed direct dependencies.
                Map<String, TaskResult> dependencyResults =
                        new LinkedHashMap<>();

                for (String dependencyId :
                        dag.getDependencies(taskId)) {

                    TaskResult dependencyResult =
                            taskResults.get(dependencyId);

                    if (dependencyResult == null) {
                        throw new IllegalStateException(
                                "Missing output from completed dependency: "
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
                        stateMachine.transition(
                                TaskStatus.READY,
                                TaskStatus.RUNNING
                        )
                );

                completionService.submit(() -> {
                    try {
                        TaskResult result = Objects.requireNonNull(
                                handler.execute(context),
                                "Task handler returned null"
                        );

                        return new TaskOutcome(taskId, result, null);

                    } catch (Exception exception) {
                        return new TaskOutcome(
                                taskId,
                                null,
                                exception
                        );
                    }
                });

                runningTasks++;
            }

            // Wait for one task to finish.
            if (runningTasks > 0) {
                Future<TaskOutcome> future = completionService.take();

                TaskOutcome outcome;

                try {
                    outcome = future.get();
                } catch (Exception exception) {
                    throw new IllegalStateException(
                            "Unexpected task execution failure",
                            exception
                    );
                }

                runningTasks--;

                String completedTaskId = outcome.taskId();

                if (outcome.failure() != null) {

                    statuses.put(
                            completedTaskId,
                            stateMachine.transition(
                                    TaskStatus.RUNNING,
                                    TaskStatus.FAILED
                            )
                    );

                    failures.put(
                            completedTaskId,
                            outcome.failure().toString()
                    );

                    blockDescendants(
                            completedTaskId,
                            dag,
                            statuses,
                            readyQueue
                    );

                } else {

                    statuses.put(
                            completedTaskId,
                            stateMachine.transition(
                                    TaskStatus.RUNNING,
                                    TaskStatus.COMPLETED
                            )
                    );

                    // Save the output before releasing dependents.
                    taskResults.put(
                            completedTaskId,
                            outcome.result()
                    );

                    // Update dependency counts.
                    for (String dependent :
                            dag.getDependents(completedTaskId)) {

                        if (statuses.get(dependent) != TaskStatus.PENDING) {
                            continue;
                        }

                        int remaining =
                                remainingDependencies.get(dependent) - 1;

                        remainingDependencies.put(dependent, remaining);

                        if (remaining == 0) {
                            statuses.put(
                                    dependent,
                                    stateMachine.transition(
                                            TaskStatus.PENDING,
                                            TaskStatus.READY
                                    )
                            );

                            readyQueue.add(dependent);
                        }
                    }
                }
            }
        }

        return new WorkflowExecutionResult(
                workflowId,
                statuses,
                failures,
                taskResults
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

        List<String> visited = new ArrayList<>();

        while (!queue.isEmpty()) {
            String taskId = queue.poll();

            if (visited.contains(taskId)) {
                continue;
            }

            visited.add(taskId);

            TaskStatus currentStatus = statuses.get(taskId);

            if (currentStatus == TaskStatus.PENDING
                    || currentStatus == TaskStatus.READY) {

                statuses.put(
                        taskId,
                        stateMachine.transition(
                                currentStatus,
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
            Exception failure
    ) {
    }
}