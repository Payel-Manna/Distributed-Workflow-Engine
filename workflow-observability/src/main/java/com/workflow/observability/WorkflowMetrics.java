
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
    private final Counter taskRecoveries;
    private final Counter heartbeatFailures;
    private final Counter leaseRenewalFailures;

    private final AtomicLong lastSuccessfulHeartbeatMillis =
        new AtomicLong(0);

    private final Timer taskExecutionDuration;

   

    private final AtomicInteger activeWorkers = new AtomicInteger();
    private final AtomicLong readyQueueDepth = new AtomicLong();

    // Live worker-capacity metrics.
    private final AtomicInteger activeTaskExecutions = new AtomicInteger();
    private final AtomicInteger workerCapacity = new AtomicInteger();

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
     
        heartbeatFailures = Counter.builder("worker.heartbeat.failures")
        .description("Total failed worker heartbeat attempts")
        .register(registry);

        leaseRenewalFailures = Counter.builder("worker.lease.renewal.failures")
        .description("Total task lease renewal failures")
        .register(registry);
        taskRecoveries = Counter.builder("worker.task.recoveries")
        .description("Number of successfully recovered tasks after worker lease expiration")
        .register(registry);        

        taskExecutionDuration = Timer.builder("task.execution.duration")
                .description("Task execution duration")
                .publishPercentileHistogram()
                .register(registry);

        registry.gauge("worker.active", activeWorkers);

        registry.gauge("task.queue.ready", readyQueueDepth);

        registry.gauge("worker.task.active", activeTaskExecutions);

        registry.gauge("worker.task.capacity", workerCapacity);

        registry.gauge(
                "worker.task.available",
                this,
                metrics -> metrics.availableTaskSlots()
        );
        registry.gauge(
        "worker.heartbeat.age",
        this,
        metrics -> metrics.heartbeatAgeSeconds()
);
    }
    public void heartbeatSucceeded() {
    lastSuccessfulHeartbeatMillis.set(
            System.currentTimeMillis()
    );
}

public void heartbeatFailed() {
    heartbeatFailures.increment();
}

public void leaseRenewalFailed() {
    leaseRenewalFailures.increment();
}

private double heartbeatAgeSeconds() {
    long lastHeartbeat = lastSuccessfulHeartbeatMillis.get();

    if (lastHeartbeat == 0) {
        return -1.0;
    }

    return Math.max(
            0.0,
            (System.currentTimeMillis() - lastHeartbeat) / 1000.0
    );
}
    public void taskRecovered() {
    taskRecoveries.increment();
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

    public void setWorkerCapacity(int capacity) {
        if (capacity < 0) {
            throw new IllegalArgumentException(
                    "Worker capacity cannot be negative"
            );
        }

        workerCapacity.set(capacity);
    }

    public void taskExecutionStarted() {
        activeTaskExecutions.incrementAndGet();
    }

    public void taskExecutionFinished() {
        activeTaskExecutions.updateAndGet(
                value -> Math.max(0, value - 1)
        );
    }

    private int availableTaskSlots() {
        return Math.max(
                0,
                workerCapacity.get() - activeTaskExecutions.get()
        );
    }

    public MeterRegistry registry() {
        return registry;
    }
}
