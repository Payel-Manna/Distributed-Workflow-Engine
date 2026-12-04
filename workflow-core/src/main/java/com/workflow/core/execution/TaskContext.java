package com.workflow.core.execution;

import java.util.Map;
import java.util.Objects;

public record TaskContext(
        String workflowId,
        String taskId,
        Map<String, TaskResult> dependencyResults
) {

    public TaskContext {
        Objects.requireNonNull(workflowId);
        Objects.requireNonNull(taskId);
        dependencyResults = Map.copyOf(dependencyResults);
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
}