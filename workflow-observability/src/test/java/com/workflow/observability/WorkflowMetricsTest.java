
package com.workflow.observability;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowMetricsTest {

    @Test
    void shouldRecordWorkflowAndTaskMetrics() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        WorkflowMetrics metrics = new WorkflowMetrics(registry);

        metrics.workflowStarted();
        metrics.workflowCompleted();
        metrics.workflowFailed();

        metrics.taskStarted();
        metrics.taskCompleted();
        metrics.taskFailed();
        metrics.taskRetried();

        assertEquals(
                1.0,
                registry.get("workflow.executions")
                        .tag("outcome", "started")
                        .counter()
                        .count()
        );

        assertEquals(
                1.0,
                registry.get("task.executions")
                        .tag("outcome", "completed")
                        .counter()
                        .count()
        );

        assertEquals(
                1.0,
                registry.get("task.retries").counter().count()
        );

        registry.close();
    }

    @Test
    void shouldTrackActiveWorkers() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        WorkflowMetrics metrics = new WorkflowMetrics(registry);

        metrics.workerRegistered();
        metrics.workerRegistered();

        assertEquals(
                2.0,
                registry.get("worker.active").gauge().value()
        );

        metrics.workerStopped();

        assertEquals(
                1.0,
                registry.get("worker.active").gauge().value()
        );

        registry.close();
    }

    @Test
    void shouldTrackReadyQueueDepth() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        WorkflowMetrics metrics = new WorkflowMetrics(registry);

        metrics.setReadyQueueDepth(42);

        assertEquals(
                42.0,
                registry.get("task.queue.ready").gauge().value()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> metrics.setReadyQueueDepth(-1)
        );

        registry.close();
    }

    @Test
    void shouldRecordTaskDuration() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        WorkflowMetrics metrics = new WorkflowMetrics(registry);

        metrics.recordTaskDuration(250, TimeUnit.MILLISECONDS);

        assertEquals(
                0.25,
                registry.get("task.execution.duration").timer().totalTime(
                        TimeUnit.SECONDS
                ),
                0.0001
        );

        registry.close();
    }
}
