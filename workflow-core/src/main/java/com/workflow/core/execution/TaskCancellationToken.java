
package com.workflow.core.execution;

import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicReference;

public final class TaskCancellationToken {

    private final AtomicReference<String> cancellationReason =
            new AtomicReference<>();

    public void cancel() {
        cancel("Task execution was cancelled");
    }

    public void cancel(String reason) {
        String actualReason = reason == null || reason.isBlank()
                ? "Task execution was cancelled"
                : reason;

        cancellationReason.compareAndSet(null, actualReason);
    }

    public boolean isCancellationRequested() {
        return cancellationReason.get() != null;
    }

    public String cancellationReason() {
        return cancellationReason.get();
    }

    public void throwIfCancellationRequested() {
        String reason = cancellationReason.get();

        if (reason != null) {
            throw new CancellationException(reason);
        }
    }
}
