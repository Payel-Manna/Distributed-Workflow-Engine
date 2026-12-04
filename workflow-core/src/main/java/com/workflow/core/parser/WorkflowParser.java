package com.workflow.core.parser;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.exception.WorkflowParseException;
import com.workflow.core.model.WorkflowDefinition;

import java.io.IOException;

public class WorkflowParser {

    private final ObjectMapper objectMapper;

    public WorkflowParser(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public WorkflowDefinition parse(String json) {

        if (json == null || json.isBlank()) {
            throw new WorkflowParseException(
                    "Workflow JSON cannot be empty",
                    new IllegalArgumentException("Empty input")
            );
        }

        try {
            WorkflowDefinition workflow =
                    objectMapper.readValue(json, WorkflowDefinition.class);

            if (workflow == null) {
                throw new IllegalArgumentException("Empty workflow");
            }

            return workflow;

        } catch (IOException | IllegalArgumentException e) {
            throw new WorkflowParseException(
                    "Failed to parse workflow JSON",
                    e
            );
        }
    }
}