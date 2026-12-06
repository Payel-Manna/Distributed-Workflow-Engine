
package com.workflow.core.model;

import java.util.List;
import java.util.Objects;

public record TaskDefinition(
        String id,
        List<String> dependencies,
        RetryPolicy retryPolicy
) {

    public TaskDefinition {
        Objects.requireNonNull(id, "Task ID cannot be null");
        Objects.requireNonNull(
                dependencies,
                "Dependencies cannot be null"
        );

        if (id.isBlank()) {
            throw new IllegalArgumentException(
                    "Task ID cannot be blank"
            );
        }

        dependencies = List.copyOf(dependencies);

        // Backward compatibility with JSON that does not specify
        // a retry policy.
        retryPolicy = retryPolicy == null
                ? RetryPolicy.noRetries()
                : retryPolicy;
    }

    /**
     * Preserves compatibility with all existing two-argument callers.
     */
    public TaskDefinition(String id, List<String> dependencies) {
        this(id, dependencies, RetryPolicy.noRetries());
    }
}
