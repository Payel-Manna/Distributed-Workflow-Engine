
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
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class WorkflowSubmissionService {

    private final WorkflowParser parser;
    private final DAGValidator dagValidator;
    private final WorkflowDefinitionSerializer serializer;
    private final WorkflowPersistenceService persistenceService;

    public WorkflowSubmissionService(
            ObjectMapper objectMapper,
            WorkflowDefinitionSerializer serializer,
            WorkflowPersistenceService persistenceService
    ) {
        Objects.requireNonNull(objectMapper);

        this.parser = new WorkflowParser(objectMapper);
        this.dagValidator = new DAGValidator();
        this.serializer = Objects.requireNonNull(serializer);
        this.persistenceService = Objects.requireNonNull(persistenceService);
    }

    /**
     * Existing behavior: every call creates a new execution.
     */
    public SubmissionResult submit(String workflowJson)
            throws SQLException {

        return submitInternal(workflowJson, null);
    }

    /**
     * Idempotent submission when a key is supplied.
     */
    public SubmissionResult submit(
            String workflowJson,
            String idempotencyKey
    ) throws SQLException {

        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return submit(workflowJson);
        }

        String normalizedKey = idempotencyKey.trim();

        if (normalizedKey.length() > 255) {
            throw new IllegalArgumentException(
                    "Idempotency-Key must not exceed 255 characters"
            );
        }

        return submitInternal(workflowJson, normalizedKey);
    }

    private SubmissionResult submitInternal(
            String workflowJson,
            String idempotencyKey
    ) throws SQLException {

        WorkflowDefinition definition = parser.parse(workflowJson);
        DAG dag = dagValidator.validate(definition);

        String definitionJson = serializer.serialize(definition);

        String requestHash = idempotencyKey == null
                ? null
                : sha256(definitionJson);

        UUID workflowExecutionId = UUID.randomUUID();
        Instant now = Instant.now();

        WorkflowExecutionData workflow = new WorkflowExecutionData(
                workflowExecutionId,
                definition.workflowId(),
                "CREATED",
                definitionJson,
                now,
                null,
                null,
                0,
                0,
                idempotencyKey,
                requestHash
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
                            null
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

        if (!saveResult.created()
                && !requestHash.equals(persistedWorkflow.requestHash())) {

            throw new IdempotencyConflictException(
                    "This Idempotency-Key has already been used "
                            + "with a different workflow payload"
            );
        }

        return new SubmissionResult(
                persistedWorkflow.id(),
                persistedWorkflow.workflowId(),
                persistedWorkflow.status(),
                taskExecutions.size(),
                persistedWorkflow.createdAt(),
                !saveResult.created()
        );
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
            boolean replayed
    ) {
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
                    false
            );
        }
    }
}
