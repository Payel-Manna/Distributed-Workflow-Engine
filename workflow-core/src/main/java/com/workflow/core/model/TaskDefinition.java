package com.workflow.core.model;

import java.util.List;
import java.util.Objects;

public record TaskDefinition(
        String id,
        List<String> dependencies,
        RetryPolicy retryPolicy,
        int priority
) {

    public TaskDefinition {
        Objects.requireNonNull(id, "Task ID cannot be null");
        Objects.requireNonNull(dependencies, "Dependencies cannot be null");

        if (id.isBlank()) {
            throw new IllegalArgumentException("Task ID cannot be blank");
        }

        dependencies = List.copyOf(dependencies);

        retryPolicy = retryPolicy == null
                ? RetryPolicy.noRetries()
                : retryPolicy;
    }

    public TaskDefinition(
            String id,
            List<String> dependencies,
            RetryPolicy retryPolicy
    ) {
        this(id, dependencies, retryPolicy, 0);
    }

    public TaskDefinition(String id, List<String> dependencies) {
        this(id, dependencies, RetryPolicy.noRetries(), 0);
    }
}