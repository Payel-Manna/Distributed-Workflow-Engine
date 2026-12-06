
package com.workflow.core.execution;

public interface TaskAttemptListener {

    AttemptHandle onAttemptStarted(
            String taskId,
            int attemptNumber
    );

    void onAttemptSucceeded(AttemptHandle handle);

    void onAttemptFailed(
            AttemptHandle handle,
            Throwable failure
    );

    interface AttemptHandle {
    }

    TaskAttemptListener NOOP = new TaskAttemptListener() {

        private final AttemptHandle handle = new AttemptHandle() {};

        @Override
        public AttemptHandle onAttemptStarted(
                String taskId,
                int attemptNumber
        ) {
            return handle;
        }

        @Override
        public void onAttemptSucceeded(AttemptHandle handle) {
        }

        @Override
        public void onAttemptFailed(
                AttemptHandle handle,
                Throwable failure
        ) {
        }
    };
}
