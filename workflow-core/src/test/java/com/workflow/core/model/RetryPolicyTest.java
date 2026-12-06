
package com.workflow.core.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RetryPolicyTest {

    @Test
    void shouldCreateDefaultPolicyWithoutRetries() {
        RetryPolicy policy = RetryPolicy.noRetries();

        assertEquals(1, policy.maxAttempts());
        assertEquals(0, policy.initialDelayMillis());
        assertFalse(policy.canRetry(1));
    }

    @Test
    void shouldCalculateExponentialBackoff() {
        RetryPolicy policy = RetryPolicy.exponentialBackoff(
                5,
                1000,
                2.0,
                10000
        );

        assertEquals(1000, policy.delayBeforeNextAttempt(1));
        assertEquals(2000, policy.delayBeforeNextAttempt(2));
        assertEquals(4000, policy.delayBeforeNextAttempt(3));
        assertEquals(8000, policy.delayBeforeNextAttempt(4));
    }

    @Test
    void shouldRespectMaximumDelay() {
        RetryPolicy policy = RetryPolicy.exponentialBackoff(
                6,
                1000,
                2.0,
                5000
        );

        assertEquals(1000, policy.delayBeforeNextAttempt(1));
        assertEquals(2000, policy.delayBeforeNextAttempt(2));
        assertEquals(4000, policy.delayBeforeNextAttempt(3));
        assertEquals(5000, policy.delayBeforeNextAttempt(4));
        assertEquals(5000, policy.delayBeforeNextAttempt(5));
    }

    @Test
    void shouldAllowRetryUntilMaximumAttempts() {
        RetryPolicy policy = RetryPolicy.noRetries();

        assertFalse(policy.canRetry(1));

        RetryPolicy retryPolicy = RetryPolicy.exponentialBackoff(
                3, 1000, 2.0, 5000
        );

        assertTrue(retryPolicy.canRetry(1));
        assertTrue(retryPolicy.canRetry(2));
        assertFalse(retryPolicy.canRetry(3));
    }

    @Test
    void shouldRejectInvalidConfiguration() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new RetryPolicy(0, 1000, 2.0, 5000)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new RetryPolicy(3, -1, 2.0, 5000)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new RetryPolicy(3, 1000, 0.5, 5000)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new RetryPolicy(3, 1000, 2.0, 500)
        );
    }

    @Test
    void shouldRejectDelayRequestAfterAttemptsExhausted() {
        RetryPolicy policy = new RetryPolicy(
                3, 1000, 2.0, 5000
        );

        assertThrows(
                IllegalStateException.class,
                () -> policy.delayBeforeNextAttempt(3)
        );
    }
}
