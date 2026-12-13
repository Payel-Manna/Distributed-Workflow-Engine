
package com.workflow.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class WorkflowMetrics {

    private final MeterRegistry registry;

    private final Counter workflowsStarted;
    private final Counter workflowsCompleted;
    private final Counter workflowsFailed;

    private final Counter tasksStarted;
    private final Counter tasksCompleted;
    private final Counter tasksFailed;
    private final Counter taskRetries;

    private final Counter workersRegistered;
    private final Counter workersStopped;
    private final Counter leaseExpirations;

    private final Timer taskExecutionDuration;

    private final AtomicInteger activeWorkers = new AtomicInteger();
    private final AtomicLong readyQueueDepth = new AtomicLong();

    public WorkflowMetrics(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry);

        workflowsStarted = Counter.builder("workflow.executions")
                .description("Total workflows started")
                .tag("outcome", "started")
                .register(registry);

        workflowsCompleted = Counter.builder("workflow.executions")
                .description("Total workflows completed")
                .tag("outcome", "completed")
                .register(registry);

        workflowsFailed = Counter.builder("workflow.executions")
                .description("Total workflows failed")
                .tag("outcome", "failed")
                .register(registry);

        tasksStarted = Counter.builder("task.executions")
                .description("Total tasks started")
                .tag("outcome", "started")
                .register(registry);

        tasksCompleted = Counter.builder("task.executions")
                .description("Total tasks completed")
                .tag("outcome", "completed")
                .register(registry);

        tasksFailed = Counter.builder("task.executions")
                .description("Total tasks failed")
                .tag("outcome", "failed")
                .register(registry);

        taskRetries = Counter.builder("task.retries")
                .description("Total task retries")
                .register(registry);

        workersRegistered = Counter.builder("worker.registrations")
                .description("Total workers registered")
                .register(registry);

        workersStopped = Counter.builder("worker.stops")
                .description("Total workers stopped")
                .register(registry);

        leaseExpirations = Counter.builder("worker.lease.expirations")
                .description("Total expired worker leases")
                .register(registry);

        taskExecutionDuration = Timer.builder(
                        "task.execution.duration")
                .description("Task execution duration")
                .publishPercentileHistogram()
                .register(registry);

        registry.gauge(
                "worker.active",
                activeWorkers
        );

        registry.gauge(
                "task.queue.ready",
                readyQueueDepth
        );
    }

    public void workflowStarted() {
        workflowsStarted.increment();
    }

    public void workflowCompleted() {
        workflowsCompleted.increment();
    }

    public void workflowFailed() {
        workflowsFailed.increment();
    }

    public void taskStarted() {
        tasksStarted.increment();
    }

    public void taskCompleted() {
        tasksCompleted.increment();
    }

    public void taskFailed() {
        tasksFailed.increment();
    }

    public void taskRetried() {
        taskRetries.increment();
    }

    public void workerRegistered() {
        workersRegistered.increment();
        activeWorkers.incrementAndGet();
    }

    public void workerStopped() {
        workersStopped.increment();
        activeWorkers.updateAndGet(value -> Math.max(0, value - 1));
    }

    public void leaseExpired() {
        leaseExpirations.increment();
    }

    public void recordTaskDuration(long duration, TimeUnit unit) {
        if (duration < 0) {
            throw new IllegalArgumentException(
                    "Duration cannot be negative"
            );
        }

        taskExecutionDuration.record(duration, unit);
    }

    public Timer.Sample startTaskTimer() {
        return Timer.start(registry);
    }

    public void stopTaskTimer(Timer.Sample sample) {
        Objects.requireNonNull(sample).stop(taskExecutionDuration);
    }

    public void setReadyQueueDepth(long depth) {
        if (depth < 0) {
            throw new IllegalArgumentException(
                    "Queue depth cannot be negative"
            );
        }

        readyQueueDepth.set(depth);
    }

    public MeterRegistry registry() {
        return registry;
    }
}
