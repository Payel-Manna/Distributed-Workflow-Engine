package com.workflow.core.execution;

import com.workflow.core.dag.DAG;

import java.util.*;

public class ExecutionPlanner {

    public ExecutionPlan plan(DAG dag) {

        Objects.requireNonNull(dag, "DAG cannot be null");

        // Step 1: Calculate the in-degree of every task.
        Map<String, Integer> inDegree = new HashMap<>();

        for (String taskId : dag.getTasks().keySet()) {
            inDegree.put(
                    taskId,
                    dag.getDependencies(taskId).size()
            );
        }

        // Step 2: Find all tasks that have no dependencies.
        PriorityQueue<String> ready = new PriorityQueue<>();

        for (String taskId : inDegree.keySet()) {
            if (inDegree.get(taskId) == 0) {
                ready.add(taskId);
            }
        }

        List<List<String>> stages = new ArrayList<>();
        int processedTasks = 0;

        // Step 3: Process one complete stage at a time.
        while (!ready.isEmpty()) {

            // Snapshot all currently executable tasks.
            List<String> currentStage = new ArrayList<>();

            while (!ready.isEmpty()) {
                currentStage.add(ready.poll());
            }

            stages.add(List.copyOf(currentStage));

            // Step 4: Completing this stage makes some
            // dependent tasks eligible for the next stage.
            for (String taskId : currentStage) {

                processedTasks++;

                for (String dependent : dag.getDependents(taskId)) {

                    int remainingDependencies =
                            inDegree.get(dependent) - 1;

                    inDegree.put(dependent, remainingDependencies);

                    if (remainingDependencies == 0) {
                        ready.add(dependent);
                    }
                }
            }
        }

        // Step 5: Defensive cycle detection.
        if (processedTasks != dag.size()) {
            throw new IllegalStateException(
                    "Cannot create execution plan: DAG contains a cycle"
            );
        }

        return new ExecutionPlan(stages);
    }
}
