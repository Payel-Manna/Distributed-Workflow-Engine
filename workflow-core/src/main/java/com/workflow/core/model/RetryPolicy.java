
package com.workflow.core.model;

public record RetryPolicy(
        int maxAttempts,
        long initialDelayMillis,
        double backoffMultiplier,
        long maxDelayMillis
) {

    public RetryPolicy {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException(
                    "Maximum attempts must be at least 1"
            );
        }

        if (initialDelayMillis < 0) {
            throw new IllegalArgumentException(
                    "Initial delay cannot be negative"
            );
        }

        if (!Double.isFinite(backoffMultiplier)
                || backoffMultiplier < 1.0) {
            throw new IllegalArgumentException(
                    "Backoff multiplier must be finite and at least 1"
            );
        }

        if (maxDelayMillis < initialDelayMillis) {
            throw new IllegalArgumentException(
                    "Maximum delay cannot be less than initial delay"
            );
        }
    }

    /**
     * Default policy: execute exactly once, without retries.
     */
    public static RetryPolicy noRetries() {
        return new RetryPolicy(1, 0, 1.0, 0);
    }

    /**
     * Creates an exponential backoff retry policy.
     */
    public static RetryPolicy exponentialBackoff(
            int maxAttempts,
            long initialDelayMillis,
            double multiplier,
            long maxDelayMillis
    ) {
        return new RetryPolicy(
                maxAttempts,
                initialDelayMillis,
                multiplier,
                maxDelayMillis
        );
    }

    /**
     * Returns the delay after a failed attempt.
     *
     * failedAttemptNumber = 1 means the first attempt failed.
     */
    public long delayBeforeNextAttempt(int failedAttemptNumber) {

        if (failedAttemptNumber < 1) {
            throw new IllegalArgumentException(
                    "Failed attempt number must be positive"
            );
        }

        if (failedAttemptNumber >= maxAttempts) {
            throw new IllegalStateException(
                    "Maximum attempts have been exhausted"
            );
        }

        if (initialDelayMillis == 0) {
            return 0;
        }

        double delay = initialDelayMillis;

        for (int i = 1; i < failedAttemptNumber; i++) {
            delay *= backoffMultiplier;

            if (delay >= maxDelayMillis) {
                return maxDelayMillis;
            }
        }

        return Math.min((long) Math.ceil(delay), maxDelayMillis);
    }

    public boolean canRetry(int completedAttempts) {
        return completedAttempts < maxAttempts;
    }
}
