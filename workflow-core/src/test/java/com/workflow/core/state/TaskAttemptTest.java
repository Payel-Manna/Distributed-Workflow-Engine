
package com.workflow.core.state;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TaskAttemptTest {

    @Test
    void shouldCreateRunningAttempt() {
        TaskAttempt attempt = TaskAttempt.start(1);

        assertEquals(1, attempt.attemptNumber());
        assertEquals(AttemptStatus.RUNNING, attempt.status());
        assertNotNull(attempt.startedAt());
        assertNull(attempt.completedAt());
    }

    @Test
    void shouldCompleteRunningAttempt() {
        TaskAttempt attempt = TaskAttempt.start(1);

        TaskAttempt completed = attempt.complete();

        assertEquals(AttemptStatus.COMPLETED, completed.status());
        assertNotNull(completed.completedAt());
        assertTrue(completed.durationMillis() >= 0);
    }

    @Test
    void shouldFailRunningAttempt() {
        TaskAttempt attempt = TaskAttempt.start(1);

        TaskAttempt failed = attempt.fail("Network timeout");

        assertEquals(AttemptStatus.FAILED, failed.status());
        assertEquals("Network timeout", failed.errorMessage());
        assertNotNull(failed.completedAt());
    }

    @Test
    void shouldNotCompleteAnAlreadyCompletedAttempt() {
        TaskAttempt completed = TaskAttempt.start(1).complete();

        assertThrows(
                IllegalStateException.class,
                completed::complete
        );
    }

    @Test
    void shouldNotFailAnAlreadyFailedAttempt() {
        TaskAttempt failed = TaskAttempt.start(1).fail("Error");

        assertThrows(
                IllegalStateException.class,
                () -> failed.fail("Another error")
        );
    }

    @Test
    void shouldRejectAttemptNumberZero() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskAttempt(
                        0,
                        AttemptStatus.RUNNING,
                        java.time.Instant.now(),
                        null,
                        null
                )
        );
    }
}
