
package com.workflow.core.execution;

import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Thread-safe cooperative cancellation signal for task handlers.
 */
public final class TaskCancellationToken {

    private final AtomicBoolean cancellationRequested =
            new AtomicBoolean(false);

    public void cancel() {
        cancellationRequested.set(true);
    }

    public boolean isCancellationRequested() {
        return cancellationRequested.get();
    }

    public void throwIfCancellationRequested() {
        if (isCancellationRequested()) {
            throw new CancellationException(
                    "Task execution was cancelled because its worker lost ownership"
            );
        }
    }
}

