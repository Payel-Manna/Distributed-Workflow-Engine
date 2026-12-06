
package com.workflow.persistence.serializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.core.model.RetryPolicy;
import com.workflow.core.model.TaskDefinition;
import com.workflow.core.model.WorkflowDefinition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowDefinitionSerializerTest {

    private WorkflowDefinitionSerializer serializer;

    @BeforeEach
    void setUp() {
        serializer = new WorkflowDefinitionSerializer(
                new ObjectMapper()
        );
    }

    @Test
    void shouldSerializeAndDeserializeWorkflowDefinition() {

        RetryPolicy retryPolicy =
                RetryPolicy.exponentialBackoff(
                        4,
                        1000,
                        2.0,
                        10000
                );

        WorkflowDefinition original =
                new WorkflowDefinition(
                        "payment-workflow",
                        List.of(
                                new TaskDefinition(
                                        "validate-payment",
                                        List.of(),
                                        retryPolicy
                                ),
                                new TaskDefinition(
                                        "charge-payment",
                                        List.of("validate-payment"),
                                        RetryPolicy.noRetries()
                                )
                        )
                );

        String json = serializer.serialize(original);

        WorkflowDefinition restored =
                serializer.deserialize(json);

        assertEquals(original, restored);
    }

    @Test
    void shouldPreserveExponentialRetryPolicy() {

        RetryPolicy retryPolicy =
                RetryPolicy.exponentialBackoff(
                        5,
                        500,
                        2.0,
                        8000
                );

        WorkflowDefinition original =
                new WorkflowDefinition(
                        "retry-workflow",
                        List.of(
                                new TaskDefinition(
                                        "process",
                                        List.of(),
                                        retryPolicy
                                )
                        )
                );

        String json = serializer.serialize(original);

        WorkflowDefinition restored =
                serializer.deserialize(json);

        RetryPolicy restoredPolicy =
                restored.tasks().get(0).retryPolicy();

        assertEquals(5, restoredPolicy.maxAttempts());
        assertEquals(500, restoredPolicy.initialDelayMillis());
        assertEquals(2.0, restoredPolicy.backoffMultiplier());
        assertEquals(8000, restoredPolicy.maxDelayMillis());
    }

    @Test
    void shouldRejectBlankJson() {

        assertThrows(
                IllegalArgumentException.class,
                () -> serializer.deserialize(" ")
        );
    }

    @Test
    void shouldRejectInvalidJson() {

        assertThrows(
                WorkflowDefinitionSerializer
                        .WorkflowDefinitionSerializationException.class,
                () -> serializer.deserialize("{invalid-json")
        );
    }
}

