
package com.workflow.api.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.dag.DAG;
import com.workflow.core.dag.DAGValidator;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.core.parser.WorkflowParser;
import com.workflow.persistence.model.TaskDependencyData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.service.WorkflowPersistenceService;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import com.workflow.observability.WorkflowTracing;
import io.opentelemetry.api.trace.Span;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class WorkflowSubmissionService {

    private final WorkflowParser parser;
    private final DAGValidator dagValidator;
    private final WorkflowDefinitionSerializer serializer;
    private final WorkflowPersistenceService persistenceService;
    private static final Logger LOGGER =
        LoggerFactory.getLogger(WorkflowSubmissionService.class);

    private final WorkflowTracing tracing;

    public WorkflowSubmissionService(
        ObjectMapper objectMapper,
        WorkflowDefinitionSerializer serializer,
        WorkflowPersistenceService persistenceService
) {
    this(objectMapper, serializer, persistenceService, null);
}

public WorkflowSubmissionService(
        ObjectMapper objectMapper,
        WorkflowDefinitionSerializer serializer,
        WorkflowPersistenceService persistenceService,
        WorkflowTracing tracing
) {
    Objects.requireNonNull(objectMapper);

    this.parser = new WorkflowParser(objectMapper);
    this.dagValidator = new DAGValidator();
    this.serializer = Objects.requireNonNull(serializer);
    this.persistenceService = Objects.requireNonNull(persistenceService);
    this.tracing = tracing;
}

    /**
     * Existing behavior: every call creates a new execution.
     */
    public SubmissionResult submit(String workflowJson)
            throws SQLException {

        return submitInternal(workflowJson, null, null,null ,null);
    }

    /**
     * Existing idempotent submission behavior.
     */
    public SubmissionResult submit(
            String workflowJson,
            String idempotencyKey
    ) throws SQLException {

        return submit(workflowJson, idempotencyKey, null,null ,null);
    }

    /**
     * Submit a workflow with an optional execution timeout.
     */
    public SubmissionResult submit(
            String workflowJson,
            Duration timeout
    ) throws SQLException {

        return submitInternal(workflowJson, null, timeout,null ,null);
    }

    /**
     * Idempotent submission with an optional execution timeout.
     */
    public SubmissionResult submit(
            String workflowJson,
            String idempotencyKey,
            Duration timeout
    ) throws SQLException {

        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return submitInternal(workflowJson, null, timeout,null ,null);
        }

        String normalizedKey = idempotencyKey.trim();

        if (normalizedKey.length() > 255) {
            throw new IllegalArgumentException(
                    "Idempotency-Key must not exceed 255 characters"
            );
        }

        return submitInternal(workflowJson, normalizedKey, timeout,null,null);
    }

    private SubmissionResult submitInternal(
            String workflowJson,
            String idempotencyKey,
            Duration timeout,
            String traceparent,
           String tracestate
    ) throws SQLException {

        validateTimeout(timeout);

        WorkflowDefinition definition = parser.parse(workflowJson);
        DAG dag = dagValidator.validate(definition);

        String definitionJson = serializer.serialize(definition);

        Instant now = Instant.now();

        Instant deadlineAt = calculateDeadline(now, timeout);

        String requestHash = idempotencyKey == null
                ? null
                : calculateRequestHash(definitionJson, timeout);

        UUID workflowExecutionId = UUID.randomUUID();

        WorkflowExecutionData workflow = new WorkflowExecutionData(
                workflowExecutionId,
                definition.workflowId(),
                "CREATED",
                definitionJson,
                now,
                null,
                null,
                deadlineAt,
                0,
                0,
                idempotencyKey,
                requestHash,
                traceparent,
                tracestate
        );

        List<TaskExecutionData> taskExecutions = new ArrayList<>();
        List<TaskDependencyData> dependencies = new ArrayList<>();

        for (TaskDefinition task : dag.getTasks().values()) {

            String initialStatus = task.dependencies().isEmpty()
                    ? "READY"
                    : "PENDING";

            taskExecutions.add(
                    new TaskExecutionData(
                            UUID.randomUUID(),
                            workflowExecutionId,
                            task.id(),
                            initialStatus,
                            null,
                            null,
                            null,
                            "{}",
                            null,
                            0,
                            null,
                            task.priority()
                    )
            );

            for (String dependency : task.dependencies()) {
                dependencies.add(
                        new TaskDependencyData(
                                workflowExecutionId,
                                task.id(),
                                dependency
                        )
                );
            }
        }

        if (idempotencyKey == null) {

            persistenceService.saveWorkflow(
                    workflow,
                    taskExecutions,
                    dependencies
            );

            return new SubmissionResult(
                    workflowExecutionId,
                    definition.workflowId(),
                    "CREATED",
                    taskExecutions.size(),
                    now,
                    deadlineAt,
                    false
            );
        }

        WorkflowPersistenceService.IdempotentSaveResult saveResult =
                persistenceService.saveWorkflowIdempotently(
                        workflow,
                        taskExecutions,
                        dependencies
                );

        WorkflowExecutionData persistedWorkflow = saveResult.workflow();

        LOGGER.info(
        "Workflow submitted: executionId={}, workflowId={}, taskCount={}",
        workflowExecutionId,
        definition.workflowId(),
        taskExecutions.size()
        );

        if (!saveResult.created()
                && !requestHash.equals(persistedWorkflow.requestHash())) {

            throw new IdempotencyConflictException(
                    "This Idempotency-Key has already been used "
                            + "with a different workflow payload or timeout"
            );
        }

        return new SubmissionResult(
                persistedWorkflow.id(),
                persistedWorkflow.workflowId(),
                persistedWorkflow.status(),
                taskExecutions.size(),
                persistedWorkflow.createdAt(),
                persistedWorkflow.deadlineAt(),
                !saveResult.created()
        );
    }
    

    public SubmissionResult submit(
        String workflowJson,
        String idempotencyKey,
        Duration timeout,
        String incomingTraceparent,
        String incomingTracestate
) throws SQLException {

    if (tracing == null) {
        return submitInternal(
                workflowJson,
                idempotencyKey,
                timeout,
                null,
                null
        );
    }

    Span span = tracing.startSpan(
            "workflow.submit",
            incomingTraceparent,
            incomingTracestate
    );

    try {
        WorkflowTracing.TraceContext context =
                tracing.contextOf(span);

        return submitInternal(
                workflowJson,
                idempotencyKey,
                timeout,
                context.traceparent(),
                context.tracestate()
        );
    } catch (RuntimeException | SQLException exception) {
        span.recordException(exception);
        span.setStatus(
                io.opentelemetry.api.trace.StatusCode.ERROR
        );
        throw exception;
    } finally {
        span.end();
    }
}


    private static void validateTimeout(Duration timeout) {

        if (timeout == null) {
            return;
        }

        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException(
                    "Workflow timeout must be greater than zero"
            );
        }

        try {
            if (timeout.toMillis() <= 0) {
                throw new IllegalArgumentException(
                        "Workflow timeout must be at least one millisecond"
                );
            }
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException(
                    "Workflow timeout is too large",
                    exception
            );
        }
    }

    private static Instant calculateDeadline(
            Instant createdAt,
            Duration timeout
    ) {

        if (timeout == null) {
            return null;
        }

        try {
            return createdAt.plus(timeout);
        } catch (DateTimeException | ArithmeticException exception) {
            throw new IllegalArgumentException(
                    "Workflow timeout exceeds the supported deadline range",
                    exception
            );
        }
    }

    private static String calculateRequestHash(
            String definitionJson,
            Duration timeout
    ) {

        // Preserve the original Day 35 hash for submissions without timeout.
        if (timeout == null) {
            return sha256(definitionJson);
        }

        String requestPayload = definitionJson
                + "\nworkflowTimeoutMillis="
                + timeout.toMillis();

        return sha256(requestPayload);
    }

    private static String sha256(String value) {

        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");

            byte[] hash = digest.digest(
                    value.getBytes(StandardCharsets.UTF_8)
            );

            return HexFormat.of().formatHex(hash);

        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException(
                    "SHA-256 algorithm is unavailable",
                    exception
            );
        }
    }

    public record SubmissionResult(
            UUID executionId,
            String workflowId,
            String status,
            int taskCount,
            Instant createdAt,
            Instant deadlineAt,
            boolean replayed
    ) {

        /**
         * Backward-compatible constructor for the previous six-field result.
         */
        public SubmissionResult(
                UUID executionId,
                String workflowId,
                String status,
                int taskCount,
                Instant createdAt,
                boolean replayed
        ) {
            this(
                    executionId,
                    workflowId,
                    status,
                    taskCount,
                    createdAt,
                    null,
                    replayed
            );
        }

        /**
         * Backward-compatible constructor for the previous five-field result.
         */
        public SubmissionResult(
                UUID executionId,
                String workflowId,
                String status,
                int taskCount,
                Instant createdAt
        ) {
            this(
                    executionId,
                    workflowId,
                    status,
                    taskCount,
                    createdAt,
                    null,
                    false
            );
        }
    }
}
