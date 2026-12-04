package com.workflow.core.model;

import java.util.List;
import java.util.Objects;

public record TaskDefinition(
        String id,
        List<String> dependencies
) {
    public TaskDefinition {
        Objects.requireNonNull(id, "Task ID cannot be null");
        Objects.requireNonNull(dependencies, "Dependencies cannot be null");

        dependencies = List.copyOf(dependencies);
    }
}