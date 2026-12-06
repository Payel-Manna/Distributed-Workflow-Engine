
package com.workflow.persistence.model;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record WorkerLeaseData(
        UUID id,
        UUID taskExecutionId,
        UUID workerId,
        UUID leaseToken,
        String status,
        Instant acquiredAt,
        Instant lastRenewedAt,
        Instant expiresAt,
        long version
) {
    public WorkerLeaseData {
        Objects.requireNonNull(id);
        Objects.requireNonNull(taskExecutionId);
        Objects.requireNonNull(workerId);
        Objects.requireNonNull(leaseToken);
        Objects.requireNonNull(status);
        Objects.requireNonNull(acquiredAt);
        Objects.requireNonNull(lastRenewedAt);
        Objects.requireNonNull(expiresAt);

        if (!status.equals("ACTIVE")
                && !status.equals("EXPIRED")
                && !status.equals("RELEASED")) {
            throw new IllegalArgumentException("Invalid lease status");
        }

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
}
