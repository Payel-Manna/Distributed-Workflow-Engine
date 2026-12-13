package com.workflow.persistence.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.execution.WorkflowStatus;
import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.core.state.TaskStatus;
import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.service.WorkflowPersistenceContext;
import com.workflow.persistence.service.WorkflowPersistenceService;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class WorkflowDemoSubmissionApplication {

    private WorkflowDemoSubmissionApplication() {
    }

    public static void main(String[] args) throws Exception {

        // Ensure the database schema is up to date.
        DatabaseMigrator.migrate();

        DatabaseConfig databaseConfig =
                DatabaseConfig.fromEnvironment();

        DatabaseConnectionFactory connectionFactory =
                new DatabaseConnectionFactory(databaseConfig);

        ObjectMapper objectMapper = new ObjectMapper();

        WorkflowDefinitionSerializer serializer =
                new WorkflowDefinitionSerializer(objectMapper);

        // These IDs must match the worker's handler registrations.
        WorkflowDefinition definition =
                new WorkflowDefinition(
                        "demo-workflow",
                        List.of(
                                new TaskDefinition(
                                        "demo-greeting",
                                        List.of(),
                                        RetryPolicy.noRetries()
                                )
                        )
                );

        String definitionJson = serializer.serialize(definition);

        UUID workflowExecutionId = UUID.randomUUID();
        UUID taskExecutionId = UUID.randomUUID();

        Instant now = Instant.now();

        WorkflowExecutionData workflow =
                new WorkflowExecutionData(
                        workflowExecutionId,
                        definition.workflowId(),
                        WorkflowStatus.RUNNING.name(),
                        definitionJson,
                        now,
                        now,
                        null,
                        0,
                        0
                );

        TaskExecutionData task =
                new TaskExecutionData(
                        taskExecutionId,
                        workflowExecutionId,
                        "demo-greeting",
                        TaskStatus.READY.name(),
                        null,
                        null,
                        null,
                        "null",
                        null,
                        0,
                        null
                );

        PostgresWorkflowExecutionRepository workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        PostgresTaskExecutionRepository taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        PostgresTaskDependencyRepository dependencyRepository =
                new PostgresTaskDependencyRepository(connectionFactory);

        WorkflowPersistenceService persistenceService =
                new WorkflowPersistenceService(
                        connectionFactory,
                        workflowRepository,
                        taskRepository,
                        dependencyRepository
                );

        WorkflowPersistenceContext context =
                persistenceService.saveWorkflow(
                        workflow,
                        List.of(task),
                        List.of()
                );

        System.out.println();
        System.out.println("======================================");
        System.out.println(" Demo Workflow Submitted Successfully");
        System.out.println("======================================");
        System.out.println("Workflow ID: " + definition.workflowId());
        System.out.println("Workflow execution ID: "
                + context.workflowExecutionId());
        System.out.println("Task ID: demo-greeting");
        System.out.println("Task execution ID: "
                + context.taskExecutionId("demo-greeting"));
        System.out.println("Initial task status: READY");
        System.out.println("======================================");
    }
}