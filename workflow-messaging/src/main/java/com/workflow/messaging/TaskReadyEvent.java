package com.workflow.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.Objects;
import java.util.UUID;

/**
 * Wake-up notification. It never assigns work: a consumer still has to claim
 * a task from PostgreSQL, so duplicates and stale events are harmless.
 */
public record TaskReadyEvent(
        UUID eventId,
        UUID taskExecutionId,
        UUID workflowExecutionId,
        String traceparent,
        String tracestate
) {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public TaskReadyEvent {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(taskExecutionId, "taskExecutionId");
        Objects.requireNonNull(workflowExecutionId, "workflowExecutionId");
    }

    public byte[] toJson() {
        ObjectNode node = MAPPER.createObjectNode()
                .put("eventId", eventId.toString())
                .put("taskExecutionId", taskExecutionId.toString())
                .put("workflowExecutionId", workflowExecutionId.toString());

        if (traceparent != null) {
            node.put("traceparent", traceparent);
        }
        if (tracestate != null) {
            node.put("tracestate", tracestate);
        }

        try {
            return MAPPER.writeValueAsBytes(node);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException(exception);
        }
    }

    /** @throws IllegalArgumentException if the payload is malformed */
    public static TaskReadyEvent fromJson(byte[] body) {
        try {
            JsonNode node = MAPPER.readTree(body);
            return new TaskReadyEvent(
                    UUID.fromString(node.path("eventId").asText()),
                    UUID.fromString(node.path("taskExecutionId").asText()),
                    UUID.fromString(node.path("workflowExecutionId").asText()),
                    node.path("traceparent").asText(null),
                    node.path("tracestate").asText(null)
            );
        } catch (IOException exception) {
            throw new IllegalArgumentException("Malformed task event", exception);
        }
    }
}
