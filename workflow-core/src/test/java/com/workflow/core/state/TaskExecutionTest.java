package com.workflow.core.state;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TaskExecutionTest {

    private final TaskStateMachine machine =
            new TaskStateMachine();

    @Test
    void shouldCreateTaskInPendingState() {

        TaskExecution task =
                TaskExecution.create("fetch-data");

        assertEquals("fetch-data", task.taskId());
        assertEquals(TaskStatus.PENDING, task.status());
    }

    @Test
    void shouldTransitionTaskThroughLifecycle() {

        TaskExecution pending =
                TaskExecution.create("fetch-data");

        TaskExecution ready =
                pending.transitionTo(TaskStatus.READY, machine);

        TaskExecution running =
                ready.transitionTo(TaskStatus.RUNNING, machine);

        TaskExecution completed =
                running.transitionTo(TaskStatus.COMPLETED, machine);

        assertEquals(TaskStatus.PENDING, pending.status());
        assertEquals(TaskStatus.READY, ready.status());
        assertEquals(TaskStatus.RUNNING, running.status());
        assertEquals(TaskStatus.COMPLETED, completed.status());
    }

    @Test
    void shouldPreserveTaskIdAcrossTransitions() {

        TaskExecution task =
                TaskExecution.create("fetch-data");

        TaskExecution ready =
                task.transitionTo(TaskStatus.READY, machine);

        assertEquals(task.taskId(), ready.taskId());
    }

    @Test
    void shouldRejectInvalidTransition() {

        TaskExecution task =
                TaskExecution.create("fetch-data");

        assertThrows(
                IllegalStateException.class,
                () -> task.transitionTo(
                        TaskStatus.COMPLETED,
                        machine
                )
        );
    }
}