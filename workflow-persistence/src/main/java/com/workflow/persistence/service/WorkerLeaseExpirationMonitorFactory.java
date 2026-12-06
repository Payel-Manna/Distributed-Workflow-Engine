
package com.workflow.persistence.service;

import com.workflow.worker.model.WorkerLease;
import com.workflow.worker.monitor.WorkerLeaseExpirationMonitor;

import java.sql.SQLException;
import java.time.Clock;
import java.util.Objects;

public final class WorkerLeaseExpirationMonitorFactory {

    private WorkerLeaseExpirationMonitorFactory() {
    }

    public static WorkerLeaseExpirationMonitor create(
            WorkerLeaseService leaseService,
            long checkIntervalMillis
    ) {
        return create(
                leaseService,
                checkIntervalMillis,
                Clock.systemUTC()
        );
    }

    public static WorkerLeaseExpirationMonitor create(
            WorkerLeaseService leaseService,
            long checkIntervalMillis,
            Clock clock
    ) {
        Objects.requireNonNull(leaseService);
        Objects.requireNonNull(clock);

        return new WorkerLeaseExpirationMonitor(
                () -> {
                    try {
                        return leaseService.findExpiredActive(
                                clock.instant()
                        );
                    } catch (SQLException exception) {
                        throw new WorkerLeaseExpirationCheckException(
                                "Could not find expired worker leases",
                                exception
                        );
                    }
                },
                lease -> expireLease(leaseService, lease, clock),
                checkIntervalMillis
        );
    }

    private static void expireLease(
            WorkerLeaseService leaseService,
            WorkerLease lease,
            Clock clock
    ) {
        try {
            leaseService.expire(
                    lease.id(),
                    clock.instant()
            );
        } catch (WorkerLeaseService.LeaseConcurrencyException
                 | IllegalStateException ignored) {
            // Another process may have renewed or expired this lease.
            // Recheck it during the next monitoring cycle.
        } catch (SQLException exception) {
            throw new WorkerLeaseExpirationCheckException(
                    "Could not expire lease: " + lease.id(),
                    exception
            );
        }
    }

    public static class WorkerLeaseExpirationCheckException
            extends RuntimeException {

        public WorkerLeaseExpirationCheckException(
                String message,
                Throwable cause
        ) {
            super(message, cause);
        }
    }
}

