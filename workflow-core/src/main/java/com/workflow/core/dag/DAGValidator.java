package com.workflow.core.dag;

import com.workflow.core.exception.InvalidWorkflowException;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;

import java.util.*;

public class DAGValidator {

    public DAG validate(WorkflowDefinition workflow) {

        if (workflow == null) {
            throw new InvalidWorkflowException(
                    "Workflow cannot be null"
            );
        }

        if (workflow.workflowId().isBlank()) {
            throw new InvalidWorkflowException(
                    "Workflow ID cannot be blank"
            );
        }

        if (workflow.tasks().isEmpty()) {
            throw new InvalidWorkflowException(
                    "Workflow must contain at least one task"
            );
        }

        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();

        // Step 1: Validate and index task IDs.
        for (TaskDefinition task : workflow.tasks()) {

            if (task == null) {
                throw new InvalidWorkflowException(
                        "Task cannot be null"
                );
            }

            if (task.id().isBlank()) {
                throw new InvalidWorkflowException(
                        "Task ID cannot be blank"
                );
            }

            if (tasks.putIfAbsent(task.id(), task) != null) {
                throw new InvalidWorkflowException(
                        "Duplicate task ID: " + task.id()
                );
            }
        }

        // Step 2: Initialize adjacency list.
        Map<String, List<String>> dependents = new LinkedHashMap<>();

        for (String taskId : tasks.keySet()) {
            dependents.put(taskId, new ArrayList<>());
        }

        // Step 3: Validate dependency relationships.
        for (TaskDefinition task : tasks.values()) {

            Set<String> seenDependencies = new HashSet<>();

            for (String dependency : task.dependencies()) {

                if (dependency == null || dependency.isBlank()) {
                    throw new InvalidWorkflowException(
                            "Invalid dependency in task: " + task.id()
                    );
                }

                if (!seenDependencies.add(dependency)) {
                    throw new InvalidWorkflowException(
                            "Duplicate dependency '" + dependency
                                    + "' in task: " + task.id()
                    );
                }

                if (dependency.equals(task.id())) {
                    throw new InvalidWorkflowException(
                            "Task cannot depend on itself: " + task.id()
                    );
                }

                if (!tasks.containsKey(dependency)) {
                    throw new InvalidWorkflowException(
                            "Unknown dependency: " + dependency
                    );
                }

                dependents.get(dependency).add(task.id());
            }
        }

        // Step 4: Validate acyclicity.
        detectCycles(tasks,dependents);

        return new DAG(tasks, dependents);
    }

    private void detectCycles(
        Map<String, TaskDefinition> tasks,
        Map<String, List<String>> dependents
) {

    Map<String, Integer> inDegree = new HashMap<>();

    Queue<String> queue = new ArrayDeque<>();

    for (TaskDefinition task : tasks.values()) {

        int degree = task.dependencies().size();

        inDegree.put(task.id(), degree);

        if (degree == 0) {
            queue.offer(task.id());
        }
    }

    int processed = 0;

    while (!queue.isEmpty()) {

        String current = queue.poll();
        processed++;

        for (String dependent : dependents.get(current)) {

            int updatedDegree =
                    inDegree.merge(dependent, -1, Integer::sum);

            if (updatedDegree == 0) {
                queue.offer(dependent);
            }
        }
    }

    if (processed != tasks.size()) {
        throw new InvalidWorkflowException(
                "Workflow contains a circular dependency"
        );
    }
}
}