package com.workflow.core.parser;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.exception.WorkflowParseException;
import com.workflow.core.model.WorkflowDefinition;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowParserTest {

    private final WorkflowParser parser =
            new WorkflowParser(new ObjectMapper());

    @Test
    void shouldParseValidWorkflowJson() {

        String json = """
                {
                  "workflowId": "data-pipeline",
                  "tasks": [
                    {
                      "id": "fetch",
                      "dependencies": []
                    },
                    {
                      "id": "validate",
                      "dependencies": ["fetch"]
                    }
                  ]
                }
                """;

        WorkflowDefinition workflow = parser.parse(json);

        assertEquals("data-pipeline", workflow.workflowId());
        assertEquals(2, workflow.tasks().size());

        assertEquals("fetch", workflow.tasks().get(0).id());
        assertEquals(
                "fetch",
                workflow.tasks().get(1).dependencies().get(0)
        );
    }

    @Test
    void shouldRejectMalformedJson() {

        String json = """
                {
                  "workflowId": "pipeline",
                  "tasks":
                """;

        assertThrows(
                WorkflowParseException.class,
                () -> parser.parse(json)
        );
    }

    @Test
    void shouldRejectEmptyJson() {

        assertThrows(
                WorkflowParseException.class,
                () -> parser.parse("")
        );
    }
}