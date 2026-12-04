package com.workflow.core.dag;

import com.workflow.core.exception.InvalidWorkflowException;
import com.workflow.core.model.TaskDefinition;

import java.util.*;

public class TopologicalSorter {

    public List<String> sort(DAG dag) {

        Map<String, Integer> inDegree = new HashMap<>();

        Queue<String> queue = new PriorityQueue<>();

        // Step 1: Calculate in-degree.
        for (TaskDefinition task : dag.getTasks().values()) {

            int degree = task.dependencies().size();

            inDegree.put(task.id(), degree);

            if (degree == 0) {
                queue.offer(task.id());
            }
        }

        List<String> result = new ArrayList<>();

        // Step 2: Process nodes with zero in-degree.
        while (!queue.isEmpty()) {

            String current = queue.poll();

            result.add(current);

            // Step 3: Process dependent nodes.
            for (String dependent : dag.getDependents(current)) {

                int updatedDegree =
                        inDegree.merge(dependent, -1, Integer::sum);

                if (updatedDegree == 0) {
                    queue.offer(dependent);
                }
            }
        }

        // Step 4: Verify all nodes were processed.
        if (result.size() != dag.size()) {
            throw new InvalidWorkflowException(
                    "Cannot sort a cyclic DAG"
            );
        }

        return List.copyOf(result);
    }
}