
package com.workflow.worker.model;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerLeaseTest {

    private final UUID taskId = UUID.randomUUID();
    private final UUID workerId = UUID.randomUUID();
    private final Instant now = Instant.parse(
            "2026-12-06T10:00:00Z"
    );

    @Test
    void shouldAcquireLease() {
        WorkerLease lease = WorkerLease.acquire(
                taskId,
                workerId,
                now,
                Duration.ofSeconds(30)
        );

        assertEquals(LeaseStatus.ACTIVE, lease.status());
        assertEquals(now, lease.acquiredAt());
        assertEquals(now, lease.lastRenewedAt());
        assertEquals(now.plusSeconds(30), lease.expiresAt());
        assertEquals(0, lease.version());
        assertNotNull(lease.leaseToken());
    }

    @Test
    void shouldRenewLease() {
        WorkerLease lease = createLease();

        WorkerLease renewed = lease.renew(
                lease.leaseToken(),
                now.plusSeconds(10),
                Duration.ofSeconds(30)
        );

        assertEquals(LeaseStatus.ACTIVE, renewed.status());
        assertEquals(now.plusSeconds(10), renewed.lastRenewedAt());
        assertEquals(now.plusSeconds(40), renewed.expiresAt());
        assertEquals(1, renewed.version());
        assertEquals(lease.id(), renewed.id());
        assertEquals(lease.leaseToken(), renewed.leaseToken());
    }

    @Test
    void shouldRejectInvalidToken() {
        WorkerLease lease = createLease();

        assertThrows(
                IllegalArgumentException.class,
                () -> lease.renew(
                        UUID.randomUUID(),
                        now.plusSeconds(5),
                        Duration.ofSeconds(30)
                )
        );
    }

    @Test
    void shouldRejectRenewalAfterExpiration() {
        WorkerLease lease = createLease();

        assertThrows(
                IllegalStateException.class,
                () -> lease.renew(
                        lease.leaseToken(),
                        now.plusSeconds(30),
                        Duration.ofSeconds(30)
                )
        );
    }

    @Test
    void shouldDetectExpiration() {
        WorkerLease lease = createLease();

        assertFalse(lease.isExpiredAt(now.plusSeconds(29)));
        assertTrue(lease.isExpiredAt(now.plusSeconds(30)));
    }

    @Test
    void shouldExpireLease() {
        WorkerLease lease = createLease();

        WorkerLease expired = lease.expire(now.plusSeconds(30));

        assertEquals(LeaseStatus.EXPIRED, expired.status());
        assertEquals(1, expired.version());
    }

    @Test
    void shouldRejectEarlyExpiration() {
        WorkerLease lease = createLease();

        assertThrows(
                IllegalStateException.class,
                () -> lease.expire(now.plusSeconds(10))
        );
    }

    @Test
    void shouldReleaseLease() {
        WorkerLease lease = createLease();

        WorkerLease released = lease.release(now.plusSeconds(10));

        assertEquals(LeaseStatus.RELEASED, released.status());
        assertEquals(1, released.version());
    }

    @Test
    void shouldRejectReleaseAfterExpiration() {
        WorkerLease lease = createLease();

        assertThrows(
                IllegalStateException.class,
                () -> lease.release(now.plusSeconds(30))
        );
    }

    @Test
    void shouldRejectRenewalOfReleasedLease() {
        WorkerLease released = createLease()
                .release(now.plusSeconds(5));

        assertThrows(
                IllegalStateException.class,
                () -> released.renew(
                        released.leaseToken(),
                        now.plusSeconds(6),
                        Duration.ofSeconds(30)
                )
        );
    }

    private WorkerLease createLease() {
        return WorkerLease.acquire(
                taskId,
                workerId,
                now,
                Duration.ofSeconds(30)
        );
    }
}
