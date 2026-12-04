package com.workflow.core.dag;

import com.workflow.core.model.TaskDefinition;

import java.util.*;

public final class DAG {

    private final Map<String, TaskDefinition> tasks;
    private final Map<String, List<String>> dependents;

    public DAG(
            Map<String, TaskDefinition> tasks,
            Map<String, List<String>> dependents
    ) {
        this.tasks = Collections.unmodifiableMap(
                new LinkedHashMap<>(tasks)
        );

        Map<String, List<String>> copied = new LinkedHashMap<>();

        dependents.forEach((taskId, children) ->
                copied.put(taskId, List.copyOf(children))
        );

        this.dependents = Collections.unmodifiableMap(copied);
    }

    public Map<String, TaskDefinition> getTasks() {
        return tasks;
    }

    public Map<String, List<String>> getDependents() {
        return dependents;
    }

    public List<String> getDependencies(String taskId) {
        TaskDefinition task = tasks.get(taskId);

        if (task == null) {
            throw new IllegalArgumentException(
                    "Unknown task: " + taskId
            );
        }

        return task.dependencies();
    }

    public List<String> getDependents(String taskId) {
        List<String> result = dependents.get(taskId);

        if (result == null) {
            throw new IllegalArgumentException(
                    "Unknown task: " + taskId
            );
        }

        return result;
    }

    public int size() {
        return tasks.size();
    }
}