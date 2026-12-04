package com.workflow.core.execution;

import com.workflow.core.dag.DAG;
import com.workflow.core.dag.DAGValidator;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionPlannerTest {

    private final ExecutionPlanner planner =
            new ExecutionPlanner();

    private DAG createDAG(TaskDefinition... tasks) {
        WorkflowDefinition workflow = new WorkflowDefinition(
                "test-workflow",
                List.of(tasks)
        );

        return new DAGValidator().validate(workflow);
    }

    @Test
    void shouldCreateParallelStages() {

        DAG dag = createDAG(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of()),
                new TaskDefinition("C", List.of("A", "B")),
                new TaskDefinition("D", List.of("B"))
        );

        ExecutionPlan plan = planner.plan(dag);

        assertEquals(
                List.of(
                        List.of("A", "B"),
                        List.of("C", "D")
                ),
                plan.stages()
        );
    }

    @Test
    void shouldHandleSequentialTasks() {

        DAG dag = createDAG(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of("A")),
                new TaskDefinition("C", List.of("B"))
        );

        ExecutionPlan plan = planner.plan(dag);

        assertEquals(
                List.of(
                        List.of("A"),
                        List.of("B"),
                        List.of("C")
                ),
                plan.stages()
        );
    }

    @Test
    void shouldHandleSingleTask() {

        DAG dag = createDAG(
                new TaskDefinition("A", List.of())
        );

        ExecutionPlan plan = planner.plan(dag);

        assertEquals(List.of(List.of("A")), plan.stages());
    }

    @Test
    void shouldCalculatePlanStatistics() {

        DAG dag = createDAG(
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of()),
                new TaskDefinition("C", List.of("A", "B")),
                new TaskDefinition("D", List.of("B"))
        );

        ExecutionPlan plan = planner.plan(dag);

        assertEquals(4, plan.totalTasks());
        assertEquals(2, plan.totalStages());
        assertEquals(2, plan.maxParallelism());
    }

    @Test
    void shouldProduceDeterministicOrdering() {

        DAG dag = createDAG(
                new TaskDefinition("C", List.of()),
                new TaskDefinition("A", List.of()),
                new TaskDefinition("B", List.of())
        );

        ExecutionPlan plan = planner.plan(dag);

        assertEquals(
                List.of(List.of("A", "B", "C")),
                plan.stages()
        );
    }
}
