
package com.workflow.api.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.workflow.api.service.WorkflowQueryService;
import com.workflow.api.service.WorkflowSubmissionService;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;
import com.workflow.persistence.service.WorkflowCancellationService;
import com.workflow.persistence.service.WorkflowPersistenceService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowApiCancellationIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;

    private PostgresWorkflowExecutionRepository workflowRepository;
    private PostgresTaskExecutionRepository taskRepository;

    private WorkflowPersistenceService persistenceService;

    private ObjectMapper objectMapper;
    private WorkflowApiServer apiServer;
    private HttpClient httpClient;

    private final List<UUID> fixtureIds = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {

        DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        PostgresTaskDependencyRepository dependencyRepository =
                new PostgresTaskDependencyRepository(connectionFactory);

        persistenceService = new WorkflowPersistenceService(
                connectionFactory,
                workflowRepository,
                taskRepository,
                dependencyRepository
        );

        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        WorkflowDefinitionSerializer serializer =
                new WorkflowDefinitionSerializer(objectMapper);

        WorkflowSubmissionService submissionService =
                new WorkflowSubmissionService(
                        objectMapper,
                        serializer,
                        persistenceService
                );

        WorkflowQueryService queryService =
                new WorkflowQueryService(
                        workflowRepository,
                        taskRepository
                );

        WorkflowCancellationService cancellationService =
                new WorkflowCancellationService(
                        connectionFactory,
                        workflowRepository,
                        taskRepository
                );

        apiServer = new WorkflowApiServer(
                "127.0.0.1",
                0,
                objectMapper,
                submissionService,
                queryService,
                cancellationService
        );

        apiServer.start();

        httpClient = HttpClient.newHttpClient();
    }

    @AfterEach
void cleanUp() throws SQLException {
    try {
        if (apiServer != null) {
            apiServer.close();
        }

        if (connectionFactory == null || fixtureIds.isEmpty()) {
            return;
        }

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "DELETE FROM workflow_executions WHERE id = ?"
             )) {

            for (UUID id : fixtureIds) {
                statement.setObject(1, id);
                statement.addBatch();
            }

            statement.executeBatch();
        }
    } finally {
        if (connectionFactory != null) {
            connectionFactory.close();
        }
    }
}

    @Test
    void shouldImmediatelyCancelCreatedWorkflow() throws Exception {

        UUID id = createWorkflow(
                "CREATED",
                "READY",
                "PENDING"
        );

        HttpResponse<String> response = cancel(id);

        assertEquals(200, response.statusCode());
        assertEquals(
                "CANCELLED",
                responseJson(response).get("status").asText()
        );

        WorkflowExecutionData workflow =
                workflowRepository.findById(id).orElseThrow();

        assertEquals("CANCELLED", workflow.status());
        assertNotNull(workflow.completedAt());

        List<TaskExecutionData> tasks =
                taskRepository.findByWorkflowExecutionId(id);

        assertEquals(2, tasks.size());

        assertTrue(tasks.stream().allMatch(
                task -> "CANCELLED".equals(task.status())
        ));
    }

    @Test
    void shouldEnterCancellingWhenRunningTasksExist() throws Exception {

        UUID id = createWorkflow(
                "RUNNING",
                "RUNNING",
                "READY",
                "PENDING"
        );

        HttpResponse<String> response = cancel(id);

        assertEquals(202, response.statusCode());
        assertEquals(
                "CANCELLING",
                responseJson(response).get("status").asText()
        );

        WorkflowExecutionData workflow =
                workflowRepository.findById(id).orElseThrow();

        assertEquals("CANCELLING", workflow.status());
        assertNull(workflow.completedAt());

        List<TaskExecutionData> tasks =
                taskRepository.findByWorkflowExecutionId(id);

        assertEquals(3, tasks.size());

        assertEquals(
                "RUNNING",
                findTask(tasks, "task-0").status()
        );

        assertEquals(
                "CANCELLED",
                findTask(tasks, "task-1").status()
        );

        assertEquals(
                "CANCELLED",
                findTask(tasks, "task-2").status()
        );
    }

    @Test
    void shouldReturnAcceptedWhenCancellationIsRepeatedWhileCancelling()
            throws Exception {

        UUID id = createWorkflow(
                "RUNNING",
                "RUNNING"
        );

        HttpResponse<String> firstResponse = cancel(id);
        HttpResponse<String> secondResponse = cancel(id);

        assertEquals(202, firstResponse.statusCode());
        assertEquals(202, secondResponse.statusCode());

        assertEquals(
                "CANCELLING",
                workflowRepository.findById(id)
                        .orElseThrow()
                        .status()
        );
    }

    @Test
    void shouldReturnOkWhenCancellationIsRepeatedAfterCompletion()
            throws Exception {

        UUID id = createWorkflow(
                "CREATED",
                "READY"
        );

        HttpResponse<String> firstResponse = cancel(id);
        HttpResponse<String> secondResponse = cancel(id);

        assertEquals(200, firstResponse.statusCode());
        assertEquals(200, secondResponse.statusCode());

        assertEquals(
                "CANCELLED",
                workflowRepository.findById(id)
                        .orElseThrow()
                        .status()
        );
    }

    @Test
    void shouldRejectCancellationOfCompletedWorkflow() throws Exception {

        UUID id = createWorkflow("COMPLETED");

        HttpResponse<String> response = cancel(id);

        assertEquals(409, response.statusCode());

        assertEquals(
                "COMPLETED",
                workflowRepository.findById(id)
                        .orElseThrow()
                        .status()
        );
    }

    @Test
    void shouldRejectCancellationOfFailedWorkflow() throws Exception {

        UUID id = createWorkflow("FAILED");

        HttpResponse<String> response = cancel(id);

        assertEquals(409, response.statusCode());

        assertEquals(
                "FAILED",
                workflowRepository.findById(id)
                        .orElseThrow()
                        .status()
        );
    }

    @Test
    void shouldReturnNotFoundForUnknownWorkflow() throws Exception {

        UUID unknownId = UUID.randomUUID();

        HttpResponse<String> response = cancel(unknownId);

        assertEquals(404, response.statusCode());

        JsonNode body = responseJson(response);

        assertTrue(body.has("error"));
    }

    private HttpResponse<String> cancel(UUID executionId)
            throws Exception {

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(
                        "http://127.0.0.1:"
                                + apiServer.getPort()
                                + "/api/workflows/"
                                + executionId
                                + "/cancel"
                ))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();

        return httpClient.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );
    }

    private JsonNode responseJson(HttpResponse<String> response)
            throws Exception {

        return objectMapper.readTree(response.body());
    }

    private UUID createWorkflow(
            String workflowStatus,
            String... taskStatuses
    ) throws SQLException {

        UUID workflowId = UUID.randomUUID();
        fixtureIds.add(workflowId);

        Instant now = Instant.now();

        boolean started = !"CREATED".equals(workflowStatus);
        boolean completed = "COMPLETED".equals(workflowStatus)
                || "FAILED".equals(workflowStatus)
                || "CANCELLED".equals(workflowStatus);

        WorkflowExecutionData workflow = new WorkflowExecutionData(
                workflowId,
                "cancellation-test-" + workflowId,
                workflowStatus,
                "{\"tasks\":[]}",
                now,
                started ? now : null,
                completed ? now : null,
                0,
                0,
                null,
                null
        );

        List<TaskExecutionData> tasks = new ArrayList<>();

        for (int i = 0; i < taskStatuses.length; i++) {

            String status = taskStatuses[i];

            boolean taskStarted = "RUNNING".equals(status)
                    || "COMPLETED".equals(status)
                    || "FAILED".equals(status);

            boolean taskCompleted = "COMPLETED".equals(status)
                    || "FAILED".equals(status);

            tasks.add(new TaskExecutionData(
                    UUID.randomUUID(),
                    workflowId,
                    "task-" + i,
                    status,
                    taskStarted ? now : null,
                    taskCompleted ? now : null,
                    taskCompleted ? 0L : null,
                    "{}",
                    null,
                    0,
                    null
            ));
        }

        persistenceService.saveWorkflow(
                workflow,
                tasks,
                List.of()
        );

        return workflowId;
    }

    private TaskExecutionData findTask(
            List<TaskExecutionData> tasks,
            String taskId
    ) {

        return tasks.stream()
                .filter(task -> task.taskId().equals(taskId))
                .findFirst()
                .orElseThrow(() ->
                        new AssertionError("Task not found: " + taskId)
                );
    }
}
