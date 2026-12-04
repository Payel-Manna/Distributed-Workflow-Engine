package com.workflow.core.dag;

import com.workflow.core.exception.InvalidWorkflowException;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DAGValidatorTest {

    private final DAGValidator validator = new DAGValidator();

    @Test
    void shouldAcceptValidWorkflow() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "pipeline",
                List.of(
                        new TaskDefinition("fetch", List.of()),
                        new TaskDefinition("validate", List.of("fetch")),
                        new TaskDefinition("store", List.of("validate"))
                )
        );

        DAG dag = validator.validate(workflow);

        assertEquals(3, dag.size());

        assertEquals(
                List.of("validate"),
                dag.getDependents("fetch")
        );
    }

    @Test
    void shouldRejectDuplicateTaskIds() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "pipeline",
                List.of(
                        new TaskDefinition("fetch", List.of()),
                        new TaskDefinition("fetch", List.of())
                )
        );

        assertThrows(
                InvalidWorkflowException.class,
                () -> validator.validate(workflow)
        );
    }

    @Test
    void shouldRejectUnknownDependencies() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "pipeline",
                List.of(
                        new TaskDefinition("fetch", List.of("unknown"))
                )
        );

        assertThrows(
                InvalidWorkflowException.class,
                () -> validator.validate(workflow)
        );
    }

    @Test
    void shouldRejectSelfDependency() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "pipeline",
                List.of(
                        new TaskDefinition("fetch", List.of("fetch"))
                )
        );

        assertThrows(
                InvalidWorkflowException.class,
                () -> validator.validate(workflow)
        );
    }

    @Test
    void shouldRejectCircularDependency() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "pipeline",
                List.of(
                        new TaskDefinition("A", List.of("C")),
                        new TaskDefinition("B", List.of("A")),
                        new TaskDefinition("C", List.of("B"))
                )
        );

        assertThrows(
                InvalidWorkflowException.class,
                () -> validator.validate(workflow)
        );
    }

    @Test
    void shouldRejectDuplicateDependencies() {

        WorkflowDefinition workflow = new WorkflowDefinition(
                "pipeline",
                List.of(
                        new TaskDefinition("fetch", List.of()),
                        new TaskDefinition(
                                "validate",
                                List.of("fetch", "fetch")
                        )
                )
        );

        assertThrows(
                InvalidWorkflowException.class,
                () -> validator.validate(workflow)
        );
    }
}