

package com.workflow.persistence.serializer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.model.WorkflowDefinition;

import java.io.IOException;
import java.util.Objects;

public final class WorkflowDefinitionSerializer {

    private final ObjectMapper objectMapper;

    public WorkflowDefinitionSerializer(ObjectMapper objectMapper) {
        this.objectMapper = Objects.requireNonNull(
                objectMapper,
                "ObjectMapper cannot be null"
        );
    }

    public String serialize(WorkflowDefinition definition) {
        Objects.requireNonNull(
                definition,
                "Workflow definition cannot be null"
        );

        try {
            return objectMapper.writeValueAsString(definition);
        } catch (JsonProcessingException exception) {
            throw new WorkflowDefinitionSerializationException(
                    "Failed to serialize workflow definition",
                    exception
            );
        }
    }

    public WorkflowDefinition deserialize(String definitionJson) {
        if (definitionJson == null || definitionJson.isBlank()) {
            throw new IllegalArgumentException(
                    "Workflow definition JSON cannot be null or blank"
            );
        }

        try {
            return objectMapper.readValue(
                    definitionJson,
                    WorkflowDefinition.class
            );
        } catch (IOException exception) {
            throw new WorkflowDefinitionSerializationException(
                    "Failed to deserialize workflow definition",
                    exception
            );
        }
    }

    public static final class WorkflowDefinitionSerializationException
            extends RuntimeException {

        public WorkflowDefinitionSerializationException(
                String message,
                Throwable cause
        ) {
            super(message, cause);
        }
    }
}
