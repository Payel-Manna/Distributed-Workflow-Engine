
package com.workflow.persistence.service;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import com.workflow.observability.WorkflowMetrics;

/**
 * Periodically renews a task's worker lease while its handler executes.
 *
 * If renewal fails, the service records the failure and invokes the
 * supplied cancellation callback exactly once.
 */
public class LeaseRenewalService {

    private final WorkerLeaseService workerLeaseService;
    private final WorkflowMetrics metrics;

    public LeaseRenewalService(WorkerLeaseService workerLeaseService) {
    this(workerLeaseService, null);
}

public LeaseRenewalService(
        WorkerLeaseService workerLeaseService,
        WorkflowMetrics metrics
) {
    this.workerLeaseService = Objects.requireNonNull(workerLeaseService);
    this.metrics = metrics;
}

    /**
     * Starts lease renewal without a cancellation callback.
     *
     * Retained for backward compatibility.
     */
    public Session start(TaskClaim claim) {
        return start(claim, () -> {});
    }

    /**
     * Starts periodic lease renewal.
     *
     * @param claim task claim containing the lease to renew
     * @param onLeaseLost callback invoked once when renewal fails
     * @return renewal session
     */
    public Session start(
            TaskClaim claim,
            Runnable onLeaseLost
    ) {

        Objects.requireNonNull(
                claim,
                "Task claim cannot be null"
        );

        Objects.requireNonNull(
                onLeaseLost,
                "Cancellation callback cannot be null"
        );

        Duration leaseDuration = Duration.between(
                claim.lease().acquiredAt(),
                claim.lease().expiresAt()
        );

        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException(
                    "Lease duration must be positive"
            );
        }

        long intervalMillis = Math.max(
                1,
                leaseDuration.toMillis() / 3
        );

        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor(runnable -> {
                    Thread thread = new Thread(
                            runnable,
                            "lease-renewal-" + claim.lease().id()
                    );

                    thread.setDaemon(true);
                    return thread;
                });

        AtomicReference<Exception> renewalFailure =
                new AtomicReference<>();

        Object renewalLock = new Object();

        ScheduledFuture<?> future;

        try {
            future = scheduler.scheduleWithFixedDelay(
                    () -> {

                        synchronized (renewalLock) {

                            // Stop attempting renewal after the first failure.
                            if (renewalFailure.get() != null) {
                                return;
                            }

                            try {
                                workerLeaseService.renew(
                                        claim.lease().id(),
                                        claim.lease().leaseToken(),
                                        Instant.now(),
                                        leaseDuration
                                );

                            } catch (Exception exception) {

                                if (renewalFailure.compareAndSet(null, exception)) {

                                    if (metrics != null) {
                                        metrics.leaseRenewalFailed();
                                   }

                                  try {
                                      onLeaseLost.run();
                                  } catch (RuntimeException callbackException) {
                                        exception.addSuppressed(callbackException);
                                  }
                                }
                            }
                        }
                    },
                    intervalMillis,
                    intervalMillis,
                    TimeUnit.MILLISECONDS
            );

        } catch (RuntimeException exception) {
            scheduler.shutdownNow();
            throw exception;
        }

        return new Session(
                scheduler,
                future,
                renewalLock,
                renewalFailure
        );
    }

    /**
     * Represents one active lease-renewal lifecycle.
     */
    public static class Session implements AutoCloseable {

        private final ScheduledExecutorService scheduler;
        private final ScheduledFuture<?> future;
        private final Object renewalLock;
        private final AtomicReference<Exception> renewalFailure;

        private boolean stopped;

        private Session(
                ScheduledExecutorService scheduler,
                ScheduledFuture<?> future,
                Object renewalLock,
                AtomicReference<Exception> renewalFailure
        ) {
            this.scheduler = scheduler;
            this.future = future;
            this.renewalLock = renewalLock;
            this.renewalFailure = renewalFailure;
        }

        /**
         * Stops future renewals and waits for an ongoing renewal
         * operation to finish.
         */
        public synchronized void stop() {

            if (stopped) {
                return;
            }

            stopped = true;

            future.cancel(false);

            // Wait for any renewal already holding the lock.
            synchronized (renewalLock) {
                // Intentionally empty.
            }

            scheduler.shutdownNow();
        }

        /**
         * Throws if any lease renewal attempt failed.
         *
         * The executor must not persist a task outcome after this failure.
         */
        public void throwIfLost() throws SQLException {

            Exception failure = renewalFailure.get();

            if (failure != null) {
                throw new SQLException(
                        "Worker lost its lease during task execution. "
                                + "Task outcome will not be persisted.",
                        failure
                );
            }
        }

        public boolean isLeaseLost() {
            return renewalFailure.get() != null;
        }

        @Override
        public void close() {
            stop();
        }
    }
}
