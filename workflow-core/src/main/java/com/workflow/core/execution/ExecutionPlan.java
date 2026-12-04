package com.workflow.core.execution;

import java.util.List;

public record ExecutionPlan(List<List<String>> stages) {

    public ExecutionPlan {
        stages = stages.stream()
                .map(List::copyOf)
                .toList();

        stages = List.copyOf(stages);
    }

    public int totalTasks() {
        return stages.stream()
                .mapToInt(List::size)
                .sum();
    }

    public int totalStages() {
        return stages.size();
    }

    public int maxParallelism() {
        return stages.stream()
                .mapToInt(List::size)
                .max()
                .orElse(0);
    }
}
