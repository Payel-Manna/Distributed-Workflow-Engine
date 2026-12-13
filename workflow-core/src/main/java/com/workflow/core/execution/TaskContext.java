
package com.workflow.core.execution;

import java.util.Map;
import java.util.Objects;

public record TaskContext(
        String workflowId,
        String taskId,
        Map<String, TaskResult> dependencyResults,
        TaskCancellationToken cancellationToken
) {

    public TaskContext {
        Objects.requireNonNull(workflowId);
        Objects.requireNonNull(taskId);
        Objects.requireNonNull(cancellationToken);

        dependencyResults = Map.copyOf(dependencyResults);
    }

    /**
     * Backward-compatible constructor for existing handlers and tests.
     */
    public TaskContext(
            String workflowId,
            String taskId,
            Map<String, TaskResult> dependencyResults
    ) {
        this(
                workflowId,
                taskId,
                dependencyResults,
                new TaskCancellationToken()
        );
    }

    public TaskResult getDependencyResult(String dependencyTaskId) {
        TaskResult result = dependencyResults.get(dependencyTaskId);

        if (result == null) {
            throw new IllegalArgumentException(
                    "No dependency result available for: "
                            + dependencyTaskId
            );
        }

        return result;
    }

    public Object getDependencyOutput(
            String dependencyTaskId,
            String outputKey
    ) {
        TaskResult result = getDependencyResult(dependencyTaskId);

        if (!result.contains(outputKey)) {
            throw new IllegalArgumentException(
                    "Output '" + outputKey
                            + "' not found in dependency '"
                            + dependencyTaskId + "'"
            );
        }

        return result.get(outputKey);
    }

    public boolean isCancellationRequested() {
        return cancellationToken.isCancellationRequested();
    }

    public void throwIfCancellationRequested() {
        cancellationToken.throwIfCancellationRequested();
    }
}
