package com.workflow.persistence.model;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record WorkflowExecutionData(
        UUID id,
        String workflowId,
        String status,
        String definitionJson,
        Instant createdAt,
        Instant startedAt,
        Instant completedAt,
        Instant deadlineAt,
        int maxObservedConcurrency,
        long version,
        String idempotencyKey,
        String requestHash,
        String traceparent,
        String tracestate
) {
    public WorkflowExecutionData {
        Objects.requireNonNull(id, "Execution ID cannot be null");
        Objects.requireNonNull(workflowId, "Workflow ID cannot be null");
        Objects.requireNonNull(status, "Status cannot be null");
        Objects.requireNonNull(definitionJson, "Definition cannot be null");
        Objects.requireNonNull(createdAt, "Created timestamp cannot be null");

        if (maxObservedConcurrency < 0) {
            throw new IllegalArgumentException(
                    "Maximum concurrency cannot be negative"
            );
        }

        if (version < 0) {
            throw new IllegalArgumentException(
                    "Version cannot be negative"
            );
        }

        if ((idempotencyKey == null) != (requestHash == null)) {
            throw new IllegalArgumentException(
                    "Idempotency key and request hash must both be null or non-null"
            );
        }

        if (idempotencyKey != null) {
            if (idempotencyKey.isBlank() || idempotencyKey.length() > 255) {
                throw new IllegalArgumentException(
                        "Idempotency key must contain 1–255 characters"
                );
            }

            if (!requestHash.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException(
                        "Request hash must be a lowercase SHA-256 hex digest"
                );
            }
        }

        if (deadlineAt != null && deadlineAt.isBefore(createdAt)) {
            throw new IllegalArgumentException(
                    "Workflow deadline cannot be before creation time"
            );
        }

        if (traceparent != null && traceparent.length() > 128) {
            throw new IllegalArgumentException("Invalid traceparent length");
        }

        if (tracestate != null && tracestate.length() > 512) {
            throw new IllegalArgumentException("Invalid tracestate length");
        }
    }

    // Previous canonical constructor: deadline + idempotency.
    public WorkflowExecutionData(
            UUID id,
            String workflowId,
            String status,
            String definitionJson,
            Instant createdAt,
            Instant startedAt,
            Instant completedAt,
            Instant deadlineAt,
            int maxObservedConcurrency,
            long version,
            String idempotencyKey,
            String requestHash
    ) {
        this(
                id, workflowId, status, definitionJson,
                createdAt, startedAt, completedAt, deadlineAt,
                maxObservedConcurrency, version,
                idempotencyKey, requestHash, null, null
        );
    }

    // Previous constructor without deadline.
    public WorkflowExecutionData(
            UUID id,
            String workflowId,
            String status,
            String definitionJson,
            Instant createdAt,
            Instant startedAt,
            Instant completedAt,
            int maxObservedConcurrency,
            long version,
            String idempotencyKey,
            String requestHash
    ) {
        this(
                id, workflowId, status, definitionJson,
                createdAt, startedAt, completedAt, null,
                maxObservedConcurrency, version,
                idempotencyKey, requestHash, null, null
        );
    }

    // Previous constructor without idempotency.
    public WorkflowExecutionData(
            UUID id,
            String workflowId,
            String status,
            String definitionJson,
            Instant createdAt,
            Instant startedAt,
            Instant completedAt,
            int maxObservedConcurrency,
            long version
    ) {
        this(
                id, workflowId, status, definitionJson,
                createdAt, startedAt, completedAt, null,
                maxObservedConcurrency, version,
                null, null, null, null
        );
    }
}