
package com.workflow.core.execution;

import com.workflow.core.dag.DAG;
import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.state.TaskStateMachine;
import com.workflow.core.state.TaskStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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

    /**
     * Executes a workflow without external lifecycle listeners.
     */
    public WorkflowExecutionResult execute(
            String workflowId,
            DAG dag,
            Map<String, TaskHandler> handlers
    ) throws InterruptedException {

        return execute(
                workflowId,
                dag,
                handlers,
                TaskAttemptListener.NOOP,
                WorkflowLifecycleListener.NOOP
        );
    }

    /**
     * Executes a workflow with attempt-level persistence.
     */
    public WorkflowExecutionResult execute(
            String workflowId,
            DAG dag,
            Map<String, TaskHandler> handlers,
            TaskAttemptListener attemptListener
    ) throws InterruptedException {

        return execute(
                workflowId,
                dag,
                handlers,
                attemptListener,
                WorkflowLifecycleListener.NOOP
        );
    }

    /**
     * Executes a workflow with both attempt-level and task/workflow
     * lifecycle persistence.
     */
    public WorkflowExecutionResult execute(
            String workflowId,
            DAG dag,
            Map<String, TaskHandler> handlers,
            TaskAttemptListener attemptListener,
            WorkflowLifecycleListener lifecycleListener
    ) throws InterruptedException {

        Objects.requireNonNull(workflowId, "Workflow ID cannot be null");
        Objects.requireNonNull(dag, "DAG cannot be null");
        Objects.requireNonNull(handlers, "Handlers cannot be null");
        Objects.requireNonNull(
                attemptListener,
                "Attempt listener cannot be null"
        );
        Objects.requireNonNull(
                lifecycleListener,
                "Lifecycle listener cannot be null"
        );

        Instant workflowStartedAt = Instant.now();

        WorkflowStatus workflowStatus =
                workflowStateMachine.transition(
                        WorkflowStatus.CREATED,
                        WorkflowStatus.RUNNING
                );

        lifecycleListener.onWorkflowStarted(workflowStartedAt);

        Map<String, TaskStatus> statuses = new LinkedHashMap<>();
        Map<String, String> failures = new LinkedHashMap<>();
        Map<String, TaskResult> taskResults = new LinkedHashMap<>();

        Map<String, Instant> taskStartedAt = new HashMap<>();
        Map<String, Instant> taskCompletedAt = new HashMap<>();

        Map<String, Integer> remainingDependencies = new HashMap<>();

        Map<String, Integer> attemptsStarted = new HashMap<>();

        Map<String, TaskAttemptListener.AttemptHandle>
                activeAttemptHandles = new HashMap<>();

        Queue<String> readyQueue = new ArrayDeque<>();
        Queue<String> retryReadyQueue = new ArrayDeque<>();

        PriorityQueue<ScheduledRetry> scheduledRetries =
                new PriorityQueue<>(
                        Comparator.comparingLong(
                                ScheduledRetry::deadlineNanos
                        )
                );

        /*
         * Initialize task states and persist initial READY tasks.
         */
        for (String taskId : dag.getTasks().keySet()) {

            statuses.put(taskId, TaskStatus.PENDING);
            attemptsStarted.put(taskId, 0);

            int dependencyCount =
                    dag.getDependencies(taskId).size();

            remainingDependencies.put(taskId, dependencyCount);

            if (dependencyCount == 0) {

                lifecycleListener.onTaskReady(taskId);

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

            while (!readyQueue.isEmpty()
                    || !retryReadyQueue.isEmpty()
                    || runningTasks > 0
                    || !scheduledRetries.isEmpty()) {

                promoteDueRetries(
                        scheduledRetries,
                        retryReadyQueue
                );

                /*
                 * Submit due retries first.
                 * Retrying tasks remain in RUNNING state.
                 */
                while (!retryReadyQueue.isEmpty()
                        && runningTasks < maxConcurrentTasks) {

                    String taskId = retryReadyQueue.poll();

                    if (statuses.get(taskId) != TaskStatus.RUNNING) {
                        continue;
                    }

                    Future<TaskOutcome> future = submitAttempt(
                            taskId,
                            workflowId,
                            dag,
                            handlers,
                            statuses,
                            taskResults,
                            attemptsStarted,
                            taskStartedAt,
                            completionService,
                            activeHandlers,
                            peakConcurrency,
                            true,
                            attemptListener,
                            lifecycleListener,
                            activeAttemptHandles
                    );

                    inFlight.add(future);
                    runningTasks++;
                }

                /*
                 * Submit new READY tasks.
                 */
                while (!readyQueue.isEmpty()
                        && runningTasks < maxConcurrentTasks) {

                    String taskId = readyQueue.poll();

                    if (statuses.get(taskId) != TaskStatus.READY) {
                        continue;
                    }

                    TaskHandler handler = handlers.get(taskId);

                    if (handler == null) {

                        Instant completedAt = Instant.now();

                        String failureMessage =
                                "No handler registered for task";

                        lifecycleListener.onTaskFailed(
                                taskId,
                                completedAt,
                                0,
                                failureMessage
                        );

                        statuses.put(
                                taskId,
                                taskStateMachine.transition(
                                        TaskStatus.READY,
                                        TaskStatus.FAILED
                                )
                        );

                        failures.put(taskId, failureMessage);
                        taskCompletedAt.put(taskId, completedAt);

                        blockDescendants(
                                taskId,
                                dag,
                                statuses,
                                taskCompletedAt,
                                readyQueue,
                                lifecycleListener
                        );

                        continue;
                    }

                    Future<TaskOutcome> future = submitAttempt(
                            taskId,
                            workflowId,
                            dag,
                            handlers,
                            statuses,
                            taskResults,
                            attemptsStarted,
                            taskStartedAt,
                            completionService,
                            activeHandlers,
                            peakConcurrency,
                            false,
                            attemptListener,
                            lifecycleListener,
                            activeAttemptHandles
                    );

                    inFlight.add(future);
                    runningTasks++;
                }

                /*
                 * Wait for the next retry if there are no active tasks.
                 */
                if (runningTasks == 0) {

                    if (!scheduledRetries.isEmpty()) {
                        waitUntilNextRetry(scheduledRetries);
                    }

                    continue;
                }

                /*
                 * Wait for a task completion or the next retry deadline.
                 */
                Future<TaskOutcome> completedFuture;

                if (scheduledRetries.isEmpty()) {

                    completedFuture = completionService.take();

                } else {

                    long waitNanos = Math.max(
                            0L,
                            scheduledRetries.peek().deadlineNanos()
                                    - System.nanoTime()
                    );

                    completedFuture = completionService.poll(
                            waitNanos,
                            TimeUnit.NANOSECONDS
                    );

                    if (completedFuture == null) {
                        continue;
                    }
                }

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

                TaskAttemptListener.AttemptHandle attemptHandle =
                        activeAttemptHandles.remove(taskId);

                if (attemptHandle == null) {
                    throw new IllegalStateException(
                            "Missing attempt handle for task: " + taskId
                    );
                }

                if (outcome.failure() != null) {

                    attemptListener.onAttemptFailed(
                            attemptHandle,
                            outcome.failure()
                    );

                    handleFailedAttempt(
                            taskId,
                            outcome.failure(),
                            dag,
                            statuses,
                            failures,
                            taskStartedAt,
                            taskCompletedAt,
                            attemptsStarted,
                            scheduledRetries,
                            readyQueue,
                            lifecycleListener
                    );

                } else {

                    attemptListener.onAttemptSucceeded(attemptHandle);

                    handleSuccessfulAttempt(
                            taskId,
                            outcome.result(),
                            dag,
                            statuses,
                            taskResults,
                            taskStartedAt,
                            taskCompletedAt,
                            remainingDependencies,
                            readyQueue,
                            lifecycleListener
                    );
                }
            }

        } catch (InterruptedException exception) {

            cancelInFlight(inFlight);

            Thread.currentThread().interrupt();
            throw exception;

        } catch (RuntimeException exception) {

            /*
             * Persistence or coordinator failures must not leave
             * submitted tasks running unnoticed.
             */
            cancelInFlight(inFlight);
            throw exception;
        }

        boolean failed = statuses.values().stream().anyMatch(
                status -> status == TaskStatus.FAILED
                        || status == TaskStatus.BLOCKED
        );

        Instant workflowCompletedAt = Instant.now();

        workflowStatus = workflowStateMachine.transition(
                workflowStatus,
                failed
                        ? WorkflowStatus.FAILED
                        : WorkflowStatus.COMPLETED
        );

        if (failed) {

            lifecycleListener.onWorkflowFailed(
                    workflowCompletedAt,
                    peakConcurrency.get()
            );

        } else {

            lifecycleListener.onWorkflowCompleted(
                    workflowCompletedAt,
                    peakConcurrency.get()
            );
        }

        Map<String, TaskExecutionRecord> taskExecutions =
                new LinkedHashMap<>();

        for (Map.Entry<String, TaskStatus> entry :
                statuses.entrySet()) {

            String taskId = entry.getKey();

            Instant startedAt = taskStartedAt.get(taskId);
            Instant completedAt = taskCompletedAt.get(taskId);

            long duration = startedAt == null || completedAt == null
                    ? 0
                    : Duration.between(
                            startedAt,
                            completedAt
                    ).toMillis();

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

    private Future<TaskOutcome> submitAttempt(
            String taskId,
            String workflowId,
            DAG dag,
            Map<String, TaskHandler> handlers,
            Map<String, TaskStatus> statuses,
            Map<String, TaskResult> taskResults,
            Map<String, Integer> attemptsStarted,
            Map<String, Instant> taskStartedAt,
            CompletionService<TaskOutcome> completionService,
            AtomicInteger activeHandlers,
            AtomicInteger peakConcurrency,
            boolean retry,
            TaskAttemptListener attemptListener,
            WorkflowLifecycleListener lifecycleListener,
            Map<String, TaskAttemptListener.AttemptHandle>
                    activeAttemptHandles
    ) {

        TaskHandler handler = handlers.get(taskId);

        if (handler == null) {
            throw new IllegalStateException(
                    "No handler registered for task: " + taskId
            );
        }

        Map<String, TaskResult> dependencyResults =
                new LinkedHashMap<>();

        for (String dependencyId : dag.getDependencies(taskId)) {

            TaskResult dependencyResult = taskResults.get(dependencyId);

            if (dependencyResult == null) {
                throw new IllegalStateException(
                        "Missing output from dependency: " + dependencyId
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

        if (!retry) {

            Instant startedAt = Instant.now();

            /*
             * Persist RUNNING before submitting the handler.
             */
            lifecycleListener.onTaskStarted(taskId, startedAt);

            statuses.put(
                    taskId,
                    taskStateMachine.transition(
                            TaskStatus.READY,
                            TaskStatus.RUNNING
                    )
            );

            taskStartedAt.put(taskId, startedAt);

        } else if (statuses.get(taskId) != TaskStatus.RUNNING) {

            throw new IllegalStateException(
                    "Retrying task must already be RUNNING: " + taskId
            );
        }

        int attemptNumber = attemptsStarted.get(taskId) + 1;

        /*
         * Persist the attempt before submitting the handler.
         */
        TaskAttemptListener.AttemptHandle attemptHandle =
                attemptListener.onAttemptStarted(
                        taskId,
                        attemptNumber
                );

        if (attemptHandle == null) {
            throw new IllegalStateException(
                    "Attempt listener returned a null handle for task: "
                            + taskId
            );
        }

        activeAttemptHandles.put(taskId, attemptHandle);
        attemptsStarted.put(taskId, attemptNumber);

        try {

            return completionService.submit(() -> {

                int active = activeHandlers.incrementAndGet();

                peakConcurrency.accumulateAndGet(
                        active,
                        Math::max
                );

                try {

                    TaskResult result = Objects.requireNonNull(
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

        } catch (RuntimeException submissionFailure) {

            try {
                attemptListener.onAttemptFailed(
                        attemptHandle,
                        submissionFailure
                );

            } catch (RuntimeException persistenceFailure) {
                submissionFailure.addSuppressed(persistenceFailure);
            }

            activeAttemptHandles.remove(taskId);
            throw submissionFailure;
        }
    }

    private void handleFailedAttempt(
            String taskId,
            Throwable failure,
            DAG dag,
            Map<String, TaskStatus> statuses,
            Map<String, String> failures,
            Map<String, Instant> taskStartedAt,
            Map<String, Instant> taskCompletedAt,
            Map<String, Integer> attemptsStarted,
            PriorityQueue<ScheduledRetry> scheduledRetries,
            Queue<String> readyQueue,
            WorkflowLifecycleListener lifecycleListener
    ) {

        TaskDefinition taskDefinition = dag.getTasks().get(taskId);
        RetryPolicy retryPolicy = taskDefinition.retryPolicy();

        int failedAttemptNumber = attemptsStarted.get(taskId);

        if (retryPolicy.canRetry(failedAttemptNumber)) {

            long delayMillis =
                    retryPolicy.delayBeforeNextAttempt(
                            failedAttemptNumber
                    );

            long deadlineNanos =
                    System.nanoTime()
                            + TimeUnit.MILLISECONDS.toNanos(delayMillis);

            scheduledRetries.add(
                    new ScheduledRetry(taskId, deadlineNanos)
            );

            return;
        }

        Instant completedAt = Instant.now();

        String failureMessage =
                "Failed after " + failedAttemptNumber
                        + " attempt(s): " + failure;

        Instant startedAt = taskStartedAt.get(taskId);

        long durationMillis = startedAt == null
                ? 0
                : Duration.between(startedAt, completedAt).toMillis();

        /*
         * Persist final task failure before changing local state.
         * Failed intermediate attempts do not change task status.
         */
        lifecycleListener.onTaskFailed(
                taskId,
                completedAt,
                durationMillis,
                failureMessage
        );

        statuses.put(
                taskId,
                taskStateMachine.transition(
                        TaskStatus.RUNNING,
                        TaskStatus.FAILED
                )
        );

        failures.put(taskId, failureMessage);
        taskCompletedAt.put(taskId, completedAt);

        blockDescendants(
                taskId,
                dag,
                statuses,
                taskCompletedAt,
                readyQueue,
                lifecycleListener
        );
    }

    private void handleSuccessfulAttempt(
            String taskId,
            TaskResult result,
            DAG dag,
            Map<String, TaskStatus> statuses,
            Map<String, TaskResult> taskResults,
            Map<String, Instant> taskStartedAt,
            Map<String, Instant> taskCompletedAt,
            Map<String, Integer> remainingDependencies,
            Queue<String> readyQueue,
            WorkflowLifecycleListener lifecycleListener
    ) {

        Instant completedAt = Instant.now();
        Instant startedAt = taskStartedAt.get(taskId);

        long durationMillis = startedAt == null
                ? 0
                : Duration.between(startedAt, completedAt).toMillis();

        /*
         * Persist output and COMPLETED status before updating
         * the in-memory task state.
         */
        lifecycleListener.onTaskCompleted(
                taskId,
                completedAt,
                durationMillis,
                result
        );

        statuses.put(
                taskId,
                taskStateMachine.transition(
                        TaskStatus.RUNNING,
                        TaskStatus.COMPLETED
                )
        );

        taskResults.put(taskId, result);
        taskCompletedAt.put(taskId, completedAt);

        /*
         * Release dependent tasks when all prerequisites complete.
         */
        for (String dependent : dag.getDependents(taskId)) {

            if (statuses.get(dependent) != TaskStatus.PENDING) {
                continue;
            }

            int remaining =
                    remainingDependencies.get(dependent) - 1;

            remainingDependencies.put(dependent, remaining);

            if (remaining == 0) {

                lifecycleListener.onTaskReady(dependent);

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

    private void promoteDueRetries(
            PriorityQueue<ScheduledRetry> scheduledRetries,
            Queue<String> retryReadyQueue
    ) {

        long now = System.nanoTime();

        while (!scheduledRetries.isEmpty()
                && scheduledRetries.peek().deadlineNanos() - now <= 0) {

            ScheduledRetry retry = scheduledRetries.poll();
            retryReadyQueue.add(retry.taskId());
        }
    }

    private void waitUntilNextRetry(
            PriorityQueue<ScheduledRetry> scheduledRetries
    ) throws InterruptedException {

        if (scheduledRetries.isEmpty()) {
            return;
        }

        long waitNanos = Math.max(
                0L,
                scheduledRetries.peek().deadlineNanos()
                        - System.nanoTime()
        );

        if (waitNanos > 0) {
            TimeUnit.NANOSECONDS.sleep(waitNanos);
        }
    }

    private void blockDescendants(
            String failedTaskId,
            DAG dag,
            Map<String, TaskStatus> statuses,
            Map<String, Instant> taskCompletedAt,
            Queue<String> readyQueue,
            WorkflowLifecycleListener lifecycleListener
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

                Instant completedAt = Instant.now();

                lifecycleListener.onTaskBlocked(
                        taskId,
                        completedAt
                );

                statuses.put(
                        taskId,
                        taskStateMachine.transition(
                                current,
                                TaskStatus.BLOCKED
                        )
                );

                taskCompletedAt.put(taskId, completedAt);
            }

            queue.addAll(dag.getDependents(taskId));
        }
    }

    private void cancelInFlight(List<Future<TaskOutcome>> inFlight) {

        for (Future<TaskOutcome> future : inFlight) {
            future.cancel(true);
        }
    }

    private record ScheduledRetry(
            String taskId,
            long deadlineNanos
    ) {
    }

    private record TaskOutcome(
            String taskId,
            TaskResult result,
            Throwable failure
    ) {
    }
}
