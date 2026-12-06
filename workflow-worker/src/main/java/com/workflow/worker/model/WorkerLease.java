
package com.workflow.worker.model;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record WorkerLease(
        UUID id,
        UUID taskExecutionId,
        UUID workerId,
        UUID leaseToken,
        LeaseStatus status,
        Instant acquiredAt,
        Instant lastRenewedAt,
        Instant expiresAt,
        long version
) {

    public WorkerLease {
        Objects.requireNonNull(id, "Lease ID cannot be null");
        Objects.requireNonNull(
                taskExecutionId,
                "Task execution ID cannot be null"
        );
        Objects.requireNonNull(workerId, "Worker ID cannot be null");
        Objects.requireNonNull(leaseToken, "Lease token cannot be null");
        Objects.requireNonNull(status, "Lease status cannot be null");
        Objects.requireNonNull(acquiredAt, "Acquired time cannot be null");
        Objects.requireNonNull(
                lastRenewedAt,
                "Last renewed time cannot be null"
        );
        Objects.requireNonNull(expiresAt, "Expiration time cannot be null");

        if (lastRenewedAt.isBefore(acquiredAt)) {
            throw new IllegalArgumentException(
                    "Last renewal cannot precede acquisition"
            );
        }

        if (!expiresAt.isAfter(lastRenewedAt)) {
            throw new IllegalArgumentException(
                    "Expiration must be after last renewal"
            );
        }

        if (version < 0) {
            throw new IllegalArgumentException(
                    "Version cannot be negative"
            );
        }
    }

    public static WorkerLease acquire(
            UUID taskExecutionId,
            UUID workerId,
            Instant acquiredAt,
            Duration leaseDuration
    ) {
        Objects.requireNonNull(taskExecutionId);
        Objects.requireNonNull(workerId);
        Objects.requireNonNull(acquiredAt);
        validateDuration(leaseDuration);

        return new WorkerLease(
                UUID.randomUUID(),
                taskExecutionId,
                workerId,
                UUID.randomUUID(),
                LeaseStatus.ACTIVE,
                acquiredAt,
                acquiredAt,
                acquiredAt.plus(leaseDuration),
                0
        );
    }

    public WorkerLease renew(
            UUID suppliedLeaseToken,
            Instant renewedAt,
            Duration leaseDuration
    ) {
        Objects.requireNonNull(suppliedLeaseToken);
        Objects.requireNonNull(renewedAt);
        validateDuration(leaseDuration);

        if (status != LeaseStatus.ACTIVE) {
            throw new IllegalStateException(
                    "Cannot renew a non-active lease"
            );
        }

        if (!leaseToken.equals(suppliedLeaseToken)) {
            throw new IllegalArgumentException(
                    "Invalid lease token"
            );
        }

        if (!renewedAt.isBefore(expiresAt)) {
            throw new IllegalStateException(
                    "Lease has already expired"
            );
        }

        if (renewedAt.isBefore(lastRenewedAt)) {
            throw new IllegalArgumentException(
                    "Renewal time cannot move backwards"
            );
        }

        return new WorkerLease(
                id,
                taskExecutionId,
                workerId,
                leaseToken,
                LeaseStatus.ACTIVE,
                acquiredAt,
                renewedAt,
                renewedAt.plus(leaseDuration),
                version + 1
        );
    }

    public WorkerLease expire(Instant now) {
        Objects.requireNonNull(now);

        if (status != LeaseStatus.ACTIVE) {
            return this;
        }

        if (now.isBefore(expiresAt)) {
            throw new IllegalStateException(
                    "Cannot expire a lease before its expiration time"
            );
        }

        return new WorkerLease(
                id,
                taskExecutionId,
                workerId,
                leaseToken,
                LeaseStatus.EXPIRED,
                acquiredAt,
                lastRenewedAt,
                expiresAt,
                version + 1
        );
    }

    public WorkerLease release(Instant releasedAt) {
        Objects.requireNonNull(releasedAt);

        if (status != LeaseStatus.ACTIVE) {
            throw new IllegalStateException(
                    "Cannot release a non-active lease"
            );
        }

        if (!releasedAt.isBefore(expiresAt)) {
            throw new IllegalStateException(
                    "Expired lease cannot be released"
            );
        }

        return new WorkerLease(
                id,
                taskExecutionId,
                workerId,
                leaseToken,
                LeaseStatus.RELEASED,
                acquiredAt,
                lastRenewedAt,
                expiresAt,
                version + 1
        );
    }

    public boolean isExpiredAt(Instant now) {
        Objects.requireNonNull(now);

        return status == LeaseStatus.ACTIVE
                && !now.isBefore(expiresAt);
    }

    private static void validateDuration(Duration duration) {
        Objects.requireNonNull(duration, "Lease duration cannot be null");

        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(
                    "Lease duration must be positive"
            );
        }
    }
}

