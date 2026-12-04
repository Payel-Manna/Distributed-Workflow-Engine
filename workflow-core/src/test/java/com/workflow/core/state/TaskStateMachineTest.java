package com.workflow.core.state;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TaskStateMachineTest {

    private final TaskStateMachine machine =
            new TaskStateMachine();

    @Test
    void shouldAllowPendingToReady() {
        assertEquals(
                TaskStatus.READY,
                machine.transition(TaskStatus.PENDING, TaskStatus.READY)
        );
    }

    @Test
    void shouldAllowReadyToRunning() {
        assertEquals(
                TaskStatus.RUNNING,
                machine.transition(TaskStatus.READY, TaskStatus.RUNNING)
        );
    }

    @Test
    void shouldAllowRunningToCompleted() {
        assertEquals(
                TaskStatus.COMPLETED,
                machine.transition(TaskStatus.RUNNING, TaskStatus.COMPLETED)
        );
    }

    @Test
    void shouldAllowRunningToFailed() {
        assertEquals(
                TaskStatus.FAILED,
                machine.transition(TaskStatus.RUNNING, TaskStatus.FAILED)
        );
    }

    @Test
    void shouldRejectPendingToCompleted() {
        assertThrows(
                IllegalStateException.class,
                () -> machine.transition(
                        TaskStatus.PENDING,
                        TaskStatus.COMPLETED
                )
        );
    }

    @Test
    void shouldRejectCompletedToRunning() {
        assertThrows(
                IllegalStateException.class,
                () -> machine.transition(
                        TaskStatus.COMPLETED,
                        TaskStatus.RUNNING
                )
        );
    }

    @Test
    void shouldRejectFailedToReady() {
        assertThrows(
                IllegalStateException.class,
                () -> machine.transition(
                        TaskStatus.FAILED,
                        TaskStatus.READY
                )
        );
    }

    @Test
    void shouldCheckTransitionsWithoutChangingState() {
        assertTrue(
                machine.canTransition(
                        TaskStatus.PENDING,
                        TaskStatus.READY
                )
        );

        assertFalse(
                machine.canTransition(
                        TaskStatus.PENDING,
                        TaskStatus.RUNNING
                )
        );
    }
}