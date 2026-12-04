package com.workflow.core.execution;

import com.workflow.core.dag.DAG;
import com.workflow.core.dag.DAGValidator;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.core.state.TaskStateMachine;
import com.workflow.core.state.TaskStatus;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowLifecycleTest {

    private DAG createDag(TaskDefinition... tasks) {
        return new DAGValidator().validate(
                new WorkflowDefinition(
                        "lifecycle-test",
                        List.of(tasks)
                )
        );
    }

    @Test
    void shouldMarkWorkflowCompleted()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of())
        );

        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecutor executor = new WorkflowExecutor(
                    pool,
                    new TaskStateMachine(),
                    2
            );

            WorkflowExecutionResult result = executor.execute(
                    "lifecycle-test",
                    dag,
                    Map.of(
                            "A", context -> TaskResult.empty()
                    )
            );

            assertEquals(WorkflowStatus.COMPLETED, result.status());
            assertTrue(result.isSuccessful());
            assertNotNull(result.startedAt());
            assertNotNull(result.completedAt());
            assertTrue(result.completedAt().isAfter(
                    result.startedAt()
            ) || result.completedAt().equals(result.startedAt()));

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldMarkWorkflowFailedWhenTaskFails()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of())
        );

        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecutor executor = new WorkflowExecutor(
                    pool,
                    new TaskStateMachine(),
                    2
            );

            WorkflowExecutionResult result = executor.execute(
                    "lifecycle-test",
                    dag,
                    Map.of(
                            "A", context -> {
                                throw new RuntimeException("Expected failure");
                            }
                    )
            );

            assertEquals(WorkflowStatus.FAILED, result.status());
            assertFalse(result.isSuccessful());

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldRespectMaximumConcurrency()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of()),
                new TaskDefinition("C", List.of()),
                new TaskDefinition("D", List.of())
        );

        ExecutorService pool = Executors.newFixedThreadPool(4);

        CountDownLatch twoTasksStarted = new CountDownLatch(2);

        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();

        TaskHandler handler = context -> {
            int current = active.incrementAndGet();

            peak.accumulateAndGet(current, Math::max);

            twoTasksStarted.countDown();

            try {
                if (!twoTasksStarted.await(3, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Expected two tasks to run concurrently"
                    );
                }

                Thread.sleep(50);

                return TaskResult.empty();

            } finally {
                active.decrementAndGet();
            }
        };

        try {
            WorkflowExecutor executor = new WorkflowExecutor(
                    pool,
                    new TaskStateMachine(),
                    2
            );

            WorkflowExecutionResult result = executor.execute(
                    "lifecycle-test",
                    dag,
                    Map.of(
                            "A", handler,
                            "B", handler,
                            "C", handler,
                            "D", handler
                    )
            );

            assertTrue(result.isSuccessful());
            assertEquals(2, result.maxObservedConcurrency());
            assertTrue(result.maxObservedConcurrency() <= 2);
            assertEquals(4, result.completedTasks());

        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldRecordTaskExecutionMetrics()
            throws InterruptedException {

        DAG dag = createDag(
                new TaskDefinition("A", List.of())
        );

        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecutor executor = new WorkflowExecutor(
                    pool,
                    new TaskStateMachine(),
                    2
            );

            WorkflowExecutionResult result = executor.execute(
                    "lifecycle-test",
                    dag,
                    Map.of(
                            "A", context -> {
                                Thread.sleep(30);

                                return TaskResult.of(
                                        Map.of("count", 42)
                                );
                            }
                    )
            );

            TaskExecutionRecord record =
                    result.taskExecutions().get("A");

            assertNotNull(record);
            assertEquals(TaskStatus.COMPLETED, record.status());
            assertNotNull(record.startedAt());
            assertNotNull(record.completedAt());
            assertTrue(record.durationMillis() >= 0);
            assertEquals(
                    42,
                    record.result().get("count")
            );

        } finally {
            pool.shutdownNow();
        }
    }
}