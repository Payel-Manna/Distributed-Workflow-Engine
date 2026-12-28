
package com.workflow.persistence.service;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.workflow.core.dag.DAG;
import com.workflow.core.dag.DAGValidator;
import com.workflow.core.execution.TaskResult;
import com.workflow.core.execution.WorkflowExecutionResult;
import com.workflow.core.execution.WorkflowExecutor;
import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import com.workflow.core.state.AttemptStatus;
import com.workflow.core.state.TaskAttempt;
import com.workflow.core.state.TaskStateMachine;
import com.workflow.core.state.TaskStatus;
import com.workflow.core.model.WorkflowDefinition;

import com.workflow.persistence.config.DatabaseConfig;
import com.workflow.persistence.connection.DatabaseConnectionFactory;
import com.workflow.persistence.config.DatabaseMigrator;
import com.workflow.persistence.model.TaskDependencyData;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.model.WorkflowExecutionData;
import com.workflow.persistence.repository.postgres.PostgresTaskAttemptRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskDependencyRepository;
import com.workflow.persistence.repository.postgres.PostgresTaskExecutionRepository;
import com.workflow.persistence.repository.postgres.PostgresWorkflowExecutionRepository;
import com.workflow.persistence.serializer.WorkflowDefinitionSerializer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowExecutionPersistenceIntegrationTest {

    private DatabaseConnectionFactory connectionFactory;

    private PostgresWorkflowExecutionRepository workflowRepository;
    private PostgresTaskExecutionRepository taskRepository;
    private PostgresTaskDependencyRepository dependencyRepository;
    private PostgresTaskAttemptRepository attemptRepository;

    private WorkflowPersistenceService workflowPersistenceService;
    private TaskAttemptPersistenceService attemptPersistenceService;

    private UUID workflowExecutionId;
    
   

    @BeforeEach
    void setUp() {

         DatabaseMigrator.migrate();

        connectionFactory = new DatabaseConnectionFactory(
                DatabaseConfig.fromEnvironment()
        );

        workflowRepository =
                new PostgresWorkflowExecutionRepository(connectionFactory);

        taskRepository =
                new PostgresTaskExecutionRepository(connectionFactory);

        dependencyRepository =
                new PostgresTaskDependencyRepository(connectionFactory);

        attemptRepository =
                new PostgresTaskAttemptRepository(connectionFactory);

        workflowPersistenceService = new WorkflowPersistenceService(
                connectionFactory,
                workflowRepository,
                taskRepository,
                dependencyRepository
        );

        attemptPersistenceService =
                new TaskAttemptPersistenceService(attemptRepository);

        workflowExecutionId = UUID.randomUUID();
    }

    @AfterEach
    void cleanUp() throws SQLException {

        if (workflowExecutionId == null) {
            return;
        }

        try (Connection connection = connectionFactory.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "DELETE FROM workflow_executions WHERE id = ?"
             )) {

            statement.setObject(1, workflowExecutionId);
            statement.executeUpdate();
        }finally {
        if (connectionFactory != null) {
            connectionFactory.close();
        }
    }
    }

    // ==================================================
    // TEST 1: Successful workflow with retry
    // ==================================================

    @Test
    void shouldPersistWorkflowLifecycleAndEveryRetry()
            throws SQLException, InterruptedException {

        String workflowId = "payment-retry-workflow";
        String taskId = "payment-processing";

        TaskDefinition taskDefinition = new TaskDefinition(
                taskId,
                List.of(),
                RetryPolicy.exponentialBackoff(
                        2,
                        0,
                        2.0,
                        0
                )
        );

        WorkflowDefinition workflowDefinition =
                new WorkflowDefinition(
                        workflowId,
                        List.of(taskDefinition)
                );

        DAG dag = new DAGValidator().validate(workflowDefinition);

        UUID taskExecutionId = UUID.randomUUID();

        WorkflowPersistenceContext context = persistWorkflow(
                workflowId,
                List.of(taskDefinition),
                Map.of(taskId, taskExecutionId)
        );

        PostgresTaskAttemptListener attemptListener =
                new PostgresTaskAttemptListener(
                        context,
                        attemptPersistenceService,
                        "integration-test-worker"
                );

        PostgresWorkflowLifecycleListener lifecycleListener =
                createLifecycleListener(context);

        ExecutorService pool = Executors.newFixedThreadPool(2);

        AtomicInteger executionCount = new AtomicInteger();

        try {

            WorkflowExecutor executor = new WorkflowExecutor(
                    pool,
                    new TaskStateMachine()
            );

            WorkflowExecutionResult result = executor.execute(
                    workflowId,
                    dag,
                    Map.of(
                            taskId,
                            taskContext -> {

                                int currentAttempt =
                                        executionCount.incrementAndGet();

                                if (currentAttempt == 1) {
                                    throw new RuntimeException(
                                            "Temporary payment gateway failure"
                                    );
                                }

                                return TaskResult.of(
                                        Map.of(
                                                "paymentStatus",
                                                "SUCCESS"
                                        )
                                );
                            }
                    ),
                    attemptListener,
                    lifecycleListener
            );

            // ------------------------------------------
            // Verify in-memory execution
            // ------------------------------------------

            assertTrue(result.isSuccessful());
            assertEquals(2, executionCount.get());

            assertEquals(
                    TaskStatus.COMPLETED,
                    result.taskStatuses().get(taskId)
            );

            assertEquals(
                    "SUCCESS",
                    result.getTaskResult(taskId).get("paymentStatus")
            );

            // ------------------------------------------
            // Verify persisted workflow
            // ------------------------------------------

            WorkflowExecutionData persistedWorkflow =
                    workflowRepository.findById(workflowExecutionId)
                            .orElseThrow();

            assertEquals("COMPLETED", persistedWorkflow.status());
            assertNotNull(persistedWorkflow.startedAt());
            assertNotNull(persistedWorkflow.completedAt());

            assertTrue(
                    persistedWorkflow.maxObservedConcurrency() >= 1
            );

            // ------------------------------------------
            // Verify persisted task lifecycle
            // ------------------------------------------

            TaskExecutionData persistedTask =
                    taskRepository.findById(taskExecutionId)
                            .orElseThrow();

            assertEquals("COMPLETED", persistedTask.status());

            assertNotNull(persistedTask.startedAt());
            assertNotNull(persistedTask.completedAt());
            assertNotNull(persistedTask.durationMillis());

            assertTrue(persistedTask.durationMillis() >= 0);

            assertTrue(
                    persistedTask.outputJson().contains("paymentStatus")
            );

            assertTrue(
                    persistedTask.outputJson().contains("SUCCESS")
            );

            // ------------------------------------------
            // Verify attempt history
            // ------------------------------------------

            List<TaskAttempt> attempts =
                    attemptPersistenceService.findByTaskExecutionId(
                            taskExecutionId
                    );

            assertEquals(2, attempts.size());

            TaskAttempt firstAttempt = attempts.get(0);
            TaskAttempt secondAttempt = attempts.get(1);

            assertEquals(1, firstAttempt.attemptNumber());
            assertEquals(2, secondAttempt.attemptNumber());

            assertEquals(
                    AttemptStatus.FAILED,
                    firstAttempt.status()
            );

            assertEquals(
                    AttemptStatus.COMPLETED,
                    secondAttempt.status()
            );

            assertTrue(
                    firstAttempt.errorMessage().contains(
                            "Temporary payment gateway failure"
                    )
            );

            assertNotNull(firstAttempt.completedAt());
            assertNotNull(secondAttempt.completedAt());

        } finally {
            pool.shutdownNow();
        }
    }

    // ==================================================
    // TEST 2: Failed workflow and blocked descendants
    // ==================================================

    @Test
    void shouldPersistFailedWorkflowAndBlockedTasks()
            throws SQLException, InterruptedException {

        String workflowId = "failed-payment-workflow";

        String paymentTaskId = "payment-processing";
        String receiptTaskId = "generate-receipt";

        TaskDefinition paymentTask = new TaskDefinition(
                paymentTaskId,
                List.of(),
                RetryPolicy.noRetries()
        );

        TaskDefinition receiptTask = new TaskDefinition(
                receiptTaskId,
                List.of(paymentTaskId),
                RetryPolicy.noRetries()
        );

        List<TaskDefinition> definitions =
                List.of(paymentTask, receiptTask);

        WorkflowDefinition workflowDefinition =
                new WorkflowDefinition(workflowId, definitions);

        DAG dag = new DAGValidator().validate(workflowDefinition);

        UUID paymentExecutionId = UUID.randomUUID();
        UUID receiptExecutionId = UUID.randomUUID();

        WorkflowPersistenceContext context = persistWorkflow(
                workflowId,
                definitions,
                Map.of(
                        paymentTaskId, paymentExecutionId,
                        receiptTaskId, receiptExecutionId
                )
        );

        PostgresTaskAttemptListener attemptListener =
                new PostgresTaskAttemptListener(
                        context,
                        attemptPersistenceService,
                        "integration-test-worker"
                );

        PostgresWorkflowLifecycleListener lifecycleListener =
                createLifecycleListener(context);

        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {

            WorkflowExecutor executor = new WorkflowExecutor(
                    pool,
                    new TaskStateMachine()
            );

            WorkflowExecutionResult result = executor.execute(
                    workflowId,
                    dag,
                    Map.of(
                            paymentTaskId,
                            taskContext -> {
                                throw new RuntimeException(
                                        "Payment processing permanently failed"
                                );
                            }
                    ),
                    attemptListener,
                    lifecycleListener
            );

            // ------------------------------------------
            // Verify in-memory execution
            // ------------------------------------------

            assertFalse(result.isSuccessful());

            assertEquals(
                    TaskStatus.FAILED,
                    result.taskStatuses().get(paymentTaskId)
            );

            assertEquals(
                    TaskStatus.BLOCKED,
                    result.taskStatuses().get(receiptTaskId)
            );

            // ------------------------------------------
            // Verify workflow failure in PostgreSQL
            // ------------------------------------------

            WorkflowExecutionData persistedWorkflow =
                    workflowRepository.findById(workflowExecutionId)
                            .orElseThrow();

            assertEquals("FAILED", persistedWorkflow.status());
            assertNotNull(persistedWorkflow.startedAt());
            assertNotNull(persistedWorkflow.completedAt());

            // ------------------------------------------
            // Verify failed task
            // ------------------------------------------

            TaskExecutionData persistedPayment =
                    taskRepository.findById(paymentExecutionId)
                            .orElseThrow();

            assertEquals("FAILED", persistedPayment.status());

            assertNotNull(persistedPayment.startedAt());
            assertNotNull(persistedPayment.completedAt());

            assertNotNull(persistedPayment.failureMessage());

            assertTrue(
                    persistedPayment.failureMessage().contains(
                            "Payment processing permanently failed"
                    )
            );

            // ------------------------------------------
            // Verify blocked descendant
            // ------------------------------------------

            TaskExecutionData persistedReceipt =
                    taskRepository.findById(receiptExecutionId)
                            .orElseThrow();

            assertEquals("BLOCKED", persistedReceipt.status());

            assertNotNull(persistedReceipt.completedAt());

            assertNull(persistedReceipt.startedAt());

            // ------------------------------------------
            // Verify attempt history
            // ------------------------------------------

            List<TaskAttempt> attempts =
                    attemptPersistenceService.findByTaskExecutionId(
                            paymentExecutionId
                    );

            assertEquals(1, attempts.size());

            assertEquals(
                    AttemptStatus.FAILED,
                    attempts.get(0).status()
            );

            assertTrue(
                    attemptPersistenceService.findByTaskExecutionId(
                            receiptExecutionId
                    ).isEmpty()
            );

        } finally {
            pool.shutdownNow();
        }
    }

    // ==================================================
    // Helpers
    // ==================================================

   
private WorkflowPersistenceContext persistWorkflow(
        String workflowId,
        List<TaskDefinition> definitions,
        Map<String, UUID> taskExecutionIds
) throws SQLException {

    Instant createdAt = Instant.now();

    // Build the complete original workflow definition.
    WorkflowDefinition workflowDefinition =
            new WorkflowDefinition(workflowId, definitions);

    // Serialize it using the same contract recovery will use.
    WorkflowDefinitionSerializer serializer =
            new WorkflowDefinitionSerializer(new ObjectMapper());

    String definitionJson =
            serializer.serialize(workflowDefinition);

    WorkflowExecutionData workflowData =
            new WorkflowExecutionData(
                    workflowExecutionId,
                    workflowId,
                    "CREATED",
                    definitionJson,
                    createdAt,
                    null,
                    null,
                    0,
                    0
            );

    List<TaskExecutionData> taskDataList = new ArrayList<>();

    for (TaskDefinition definition : definitions) {

        UUID taskExecutionId =
                taskExecutionIds.get(definition.id());

        if (taskExecutionId == null) {
            throw new IllegalArgumentException(
                    "Missing execution ID for task: " + definition.id()
            );
        }

        taskDataList.add(
                new TaskExecutionData(
                        taskExecutionId,
                        workflowExecutionId,
                        definition.id(),
                        "PENDING",
                        null,
                        null,
                        null,
                        null,
                        null,
                        0
                )
        );
    }

    List<TaskDependencyData> dependencies = new ArrayList<>();

    for (TaskDefinition definition : definitions) {

        for (String dependencyId : definition.dependencies()) {

            dependencies.add(
                    new TaskDependencyData(
                            workflowExecutionId,
                            definition.id(),
                            dependencyId
                    )
            );
        }
    }

    return workflowPersistenceService.saveWorkflow(
            workflowData,
            taskDataList,
            dependencies
    );
}

    private PostgresWorkflowLifecycleListener createLifecycleListener(
            WorkflowPersistenceContext context
    ) {

        return new PostgresWorkflowLifecycleListener(
                context,
                workflowRepository,
                taskRepository,
                new ObjectMapper()
        );
    }


@Test
void shouldPersistAndRestoreWorkflowDefinitionWithRetryPolicies()
        throws SQLException {

    RetryPolicy retryPolicy =
            RetryPolicy.exponentialBackoff(
                    4,
                    1000,
                    2.0,
                    10000
            );

    List<TaskDefinition> definitions = List.of(
            new TaskDefinition(
                    "validate",
                    List.of(),
                    retryPolicy
            ),
            new TaskDefinition(
                    "process",
                    List.of("validate"),
                    RetryPolicy.noRetries()
            )
    );

    Map<String, UUID> taskExecutionIds = new HashMap<>();
    taskExecutionIds.put("validate", UUID.randomUUID());
    taskExecutionIds.put("process", UUID.randomUUID());

    WorkflowPersistenceContext context =
            persistWorkflow(
                    "recovery-serialization-test",
                    definitions,
                    taskExecutionIds
            );

    WorkflowExecutionData persisted =
            workflowRepository.findById(
                    context.workflowExecutionId()
            ).orElseThrow();

    WorkflowDefinitionSerializer serializer =
            new WorkflowDefinitionSerializer(new ObjectMapper());

    WorkflowDefinition restored =
            serializer.deserialize(persisted.definitionJson());

    assertEquals("recovery-serialization-test", restored.workflowId());
    assertEquals(2, restored.tasks().size());

    TaskDefinition restoredValidate =
            restored.tasks().get(0);

    assertEquals("validate", restoredValidate.id());
    assertEquals(4, restoredValidate.retryPolicy().maxAttempts());
    assertEquals(1000, restoredValidate.retryPolicy().initialDelayMillis());
    assertEquals(2.0, restoredValidate.retryPolicy().backoffMultiplier());
    assertEquals(10000, restoredValidate.retryPolicy().maxDelayMillis());

    TaskDefinition restoredProcess =
            restored.tasks().get(1);

    assertEquals("process", restoredProcess.id());
    assertEquals(List.of("validate"), restoredProcess.dependencies());
    assertEquals(1, restoredProcess.retryPolicy().maxAttempts());
}

}
