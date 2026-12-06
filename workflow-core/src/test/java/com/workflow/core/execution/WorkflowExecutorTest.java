package com.workflow.core.execution;

import com.workflow.core.dag.DAG;
import com.workflow.core.dag.DAGValidator;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.core.state.TaskStateMachine;
import com.workflow.core.state.TaskStatus;
import com.workflow.core.model.RetryPolicy;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowExecutorTest {

    private DAG createDag(TaskDefinition... tasks) {
        WorkflowDefinition workflow = new WorkflowDefinition(
                "test-workflow",
                List.of(tasks)
        );

        return new DAGValidator().validate(workflow);
    }

    private WorkflowExecutor createExecutor(ExecutorService pool) {
        return new WorkflowExecutor(pool, new TaskStateMachine());
    }

    @Test
    void shouldExecuteSingleTask() throws InterruptedException {
        DAG dag = createDag(
                new TaskDefinition("A", List.of())
        );

        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecutionResult result =
                    createExecutor(pool).execute(
                            "test-workflow",
                            dag,
                            Map.of("A", context -> TaskResult.empty())
                    );

            assertTrue(result.isSuccessful());
            assertEquals(TaskStatus.COMPLETED,
                    result.taskStatuses().get("A"));
            assertEquals(1, result.completedTasks());

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldExecuteTasksInDependencyOrder()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of("A")),
                new TaskDefinition("C", List.of("B"))
        );

        AtomicInteger executionOrder = new AtomicInteger();
        Map<String, Integer> order = new ConcurrentHashMap<>();

        ExecutorService pool = Executors.newFixedThreadPool(3);

        try {
            WorkflowExecutionResult result =
                    createExecutor(pool).execute(
                            "test-workflow",
                            dag,
                            Map.of(
                                    "A", context -> {
                                        order.put("A", executionOrder.incrementAndGet());
                                        return TaskResult.empty();
                                    },
                                    "B", context -> {
                                        order.put("B", executionOrder.incrementAndGet());
                                        return TaskResult.empty();
                                    },
                                    "C", context -> {
                                        order.put("C", executionOrder.incrementAndGet());
                                        return TaskResult.empty();
                                    }
                            )
                    );

            assertTrue(result.isSuccessful());
            assertTrue(order.get("A") < order.get("B"));
            assertTrue(order.get("B") < order.get("C"));

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldExecuteIndependentTasks()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of()),
                new TaskDefinition("C", List.of("A", "B"))
        );

        AtomicInteger completedRoots = new AtomicInteger();

        ExecutorService pool = Executors.newFixedThreadPool(3);

        try {
            WorkflowExecutionResult result =
                    createExecutor(pool).execute(
                            "test-workflow",
                            dag,
                            Map.of(
                                    "A", context -> {
                                        completedRoots.incrementAndGet();
                                        return TaskResult.empty();
                                    },
                                    "B", context -> {
                                        completedRoots.incrementAndGet();
                                        return TaskResult.empty();
                                    },
                                    "C", context -> {
                                        assertEquals(2, completedRoots.get());
                                        return TaskResult.empty();
                                    }
                            )
                    );

            assertTrue(result.isSuccessful());
            assertEquals(3, result.completedTasks());

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldPassDependencyOutputToDependentTask()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("extract", List.of()),
                new TaskDefinition("transform", List.of("extract"))
        );

        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecutionResult result =
                    createExecutor(pool).execute(
                            "test-workflow",
                            dag,
                            Map.of(
                                    "extract", context -> TaskResult.of(
                                            Map.of("records", 1000)
                                    ),
                                    "transform", context -> {
                                        Object records =
                                                context.getDependencyOutput(
                                                        "extract",
                                                        "records"
                                                );

                                        assertEquals(1000, records);

                                        return TaskResult.of(
                                                Map.of("processedRecords", records)
                                        );
                                    }
                            )
                    );

            assertTrue(result.isSuccessful());

            assertEquals(
                    1000,
                    result.getTaskResult("extract").get("records")
            );

            assertEquals(
                    1000,
                    result.getTaskResult("transform").get("processedRecords")
            );

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldPassMultipleDependencyOutputs()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of()),
                new TaskDefinition("C", List.of("A", "B"))
        );

        ExecutorService pool = Executors.newFixedThreadPool(3);

        try {
            WorkflowExecutionResult result =
                    createExecutor(pool).execute(
                            "test-workflow",
                            dag,
                            Map.of(
                                    "A", context -> TaskResult.of(
                                            Map.of("valueA", 10)
                                    ),
                                    "B", context -> TaskResult.of(
                                            Map.of("valueB", 20)
                                    ),
                                    "C", context -> {
                                        int a = (int) context.getDependencyOutput(
                                                "A", "valueA"
                                        );

                                        int b = (int) context.getDependencyOutput(
                                                "B", "valueB"
                                        );

                                        return TaskResult.of(
                                                Map.of("sum", a + b)
                                        );
                                    }
                            )
                    );

            assertTrue(result.isSuccessful());
            assertEquals(
                    30,
                    result.getTaskResult("C").get("sum")
            );

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldBlockDependentTasksWhenTaskFails()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of("A")),
                new TaskDefinition("C", List.of("B")),
                new TaskDefinition("D", List.of())
        );

        AtomicInteger independentTaskRuns = new AtomicInteger();

        ExecutorService pool = Executors.newFixedThreadPool(3);

        try {
            WorkflowExecutionResult result =
                    createExecutor(pool).execute(
                            "test-workflow",
                            dag,
                            Map.of(
                                    "A", context -> {
                                        throw new RuntimeException("Task A failed");
                                    },
                                    "B", context -> {
                                        fail("B must not execute");
                                        return TaskResult.empty();
                                    },
                                    "C", context -> {
                                        fail("C must not execute");
                                        return TaskResult.empty();
                                    },
                                    "D", context -> {
                                        independentTaskRuns.incrementAndGet();
                                        return TaskResult.empty();
                                    }
                            )
                    );

            assertEquals(TaskStatus.FAILED,
                    result.taskStatuses().get("A"));

            assertEquals(TaskStatus.BLOCKED,
                    result.taskStatuses().get("B"));

            assertEquals(TaskStatus.BLOCKED,
                    result.taskStatuses().get("C"));

            assertEquals(TaskStatus.COMPLETED,
                    result.taskStatuses().get("D"));

            assertEquals(1, independentTaskRuns.get());
            assertFalse(result.isSuccessful());

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldFailWhenTaskHandlerIsMissing()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of("A"))
        );

        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecutionResult result =
                    createExecutor(pool).execute(
                            "test-workflow",
                            dag,
                            Map.of()
                    );

            assertEquals(TaskStatus.FAILED,
                    result.taskStatuses().get("A"));

            assertEquals(TaskStatus.BLOCKED,
                    result.taskStatuses().get("B"));

            assertEquals(1, result.failedTasks());
            assertEquals(1, result.blockedTasks());

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
void shouldRetryFailedTaskAndEventuallySucceed()
        throws InterruptedException {

    DAG dag = createDag(
            new TaskDefinition(
                    "A",
                    List.of(),
                    RetryPolicy.exponentialBackoff(
                            3, 0, 2.0, 0
                    )
            )
    );

    AtomicInteger attempts = new AtomicInteger();

    ExecutorService pool = Executors.newFixedThreadPool(2);

    try {
        WorkflowExecutionResult result =
                createExecutor(pool).execute(
                        "test-workflow",
                        dag,
                        Map.of("A", context -> {
                            int attempt = attempts.incrementAndGet();

                            if (attempt < 3) {
                                throw new RuntimeException(
                                        "Temporary failure"
                                );
                            }

                            return TaskResult.of(
                                    Map.of("message", "success")
                            );
                        })
                );

        assertTrue(result.isSuccessful());
        assertEquals(3, attempts.get());

        assertEquals(
                TaskStatus.COMPLETED,
                result.taskStatuses().get("A")
        );

        assertEquals(
                "success",
                result.getTaskResult("A").get("message")
        );

    } finally {
        pool.shutdownNow();
    }
}
 @Test
void shouldFailAfterExhaustingRetryAttempts()
        throws InterruptedException {

    DAG dag = createDag(
            new TaskDefinition(
                    "A",
                    List.of(),
                    RetryPolicy.exponentialBackoff(
                            3, 0, 2.0, 0
                    )
            ),
            new TaskDefinition("B", List.of("A"))
    );

    AtomicInteger attempts = new AtomicInteger();

    ExecutorService pool = Executors.newFixedThreadPool(2);

    try {
        WorkflowExecutionResult result =
                createExecutor(pool).execute(
                        "test-workflow",
                        dag,
                        Map.of(
                                "A", context -> {
                                    attempts.incrementAndGet();

                                    throw new RuntimeException(
                                            "Permanent failure"
                                    );
                                },
                                "B", context -> {
                                    fail("B must not execute");
                                    return TaskResult.empty();
                                }
                        )
                );

        assertEquals(3, attempts.get());

        assertEquals(
                TaskStatus.FAILED,
                result.taskStatuses().get("A")
        );

        assertEquals(
                TaskStatus.BLOCKED,
                result.taskStatuses().get("B")
        );

        assertFalse(result.isSuccessful());

    } finally {
        pool.shutdownNow();
    }
}
@Test
void shouldExecuteIndependentTaskWhileAnotherTaskWaitsForRetry()
        throws InterruptedException {

    DAG dag = createDag(
            new TaskDefinition(
                    "A",
                    List.of(),
                    RetryPolicy.exponentialBackoff(
                            2, 300, 2.0, 300
                    )
            ),
            new TaskDefinition("B", List.of())
    );

    AtomicInteger attempts = new AtomicInteger();
    AtomicInteger independentTaskRuns = new AtomicInteger();

    ExecutorService pool = Executors.newFixedThreadPool(2);

    try {
        WorkflowExecutionResult result =
                createExecutor(pool).execute(
                        "test-workflow",
                        dag,
                        Map.of(
                                "A", context -> {
                                    int attempt = attempts.incrementAndGet();

                                    if (attempt == 1) {
                                        throw new RuntimeException(
                                                "Temporary failure"
                                        );
                                    }

                                    return TaskResult.empty();
                                },
                                "B", context -> {
                                    independentTaskRuns.incrementAndGet();
                                    return TaskResult.empty();
                                }
                        )
                );

        assertTrue(result.isSuccessful());
        assertEquals(2, attempts.get());
        assertEquals(1, independentTaskRuns.get());

    } finally {
        pool.shutdownNow();
    }
}

}