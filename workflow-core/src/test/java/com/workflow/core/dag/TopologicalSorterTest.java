package com.workflow.core.dag;

import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TopologicalSorterTest {

    private final DAGValidator validator = new DAGValidator();
    private final TopologicalSorter sorter = new TopologicalSorter();

    @Test
    void shouldProduceValidExecutionOrder() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "pipeline",
                List.of(
                        new TaskDefinition("fetch", List.of()),
                        new TaskDefinition("validate", List.of("fetch")),
                        new TaskDefinition("store", List.of("validate")),
                        new TaskDefinition("report", List.of("validate")),
                        new TaskDefinition(
                                "finalize",
                                List.of("store", "report")
                        )
                )
        );

        DAG dag = validator.validate(workflow);

        List<String> result = sorter.sort(dag);

        assertEquals(
                List.of(
                        "fetch",
                        "validate",
                        "report",
                        "store",
                        "finalize"
                ),
                result
        );
    }

    @Test
    void shouldHandleIndependentTasks() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "independent",
                List.of(
                        new TaskDefinition("B", List.of()),
                        new TaskDefinition("A", List.of()),
                        new TaskDefinition("C", List.of())
                )
        );

        DAG dag = validator.validate(workflow);

        List<String> result = sorter.sort(dag);

        assertEquals(List.of("A", "B", "C"), result);
    }

    @Test
    void shouldHandleSingleTask() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "single",
                List.of(
                        new TaskDefinition("only-task", List.of())
                )
        );

        DAG dag = validator.validate(workflow);

        assertEquals(
                List.of("only-task"),
                sorter.sort(dag)
        );
    }
}