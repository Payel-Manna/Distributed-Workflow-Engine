
package com.workflow.worker.monitor;

import com.workflow.worker.model.WorkerLease;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class WorkerLeaseExpirationMonitorTest {

    @Test
    void shouldProcessAllExpiredLeases() {
        WorkerLease first = createLease();
        WorkerLease second = createLease();

        List<WorkerLease> handled = new CopyOnWriteArrayList<>();

        WorkerLeaseExpirationMonitor monitor =
                new WorkerLeaseExpirationMonitor(
                        () -> List.of(first, second),
                        handled::add,
                        1000
                );

        monitor.checkNow();

        assertEquals(2, handled.size());
        assertTrue(handled.contains(first));
        assertTrue(handled.contains(second));
    }

    @Test
    void shouldDoNothingWhenNoExpiredLeasesExist() {
        AtomicInteger handledCount = new AtomicInteger();

        WorkerLeaseExpirationMonitor monitor =
                new WorkerLeaseExpirationMonitor(
                        List::of,
                        lease -> handledCount.incrementAndGet(),
                        1000
                );

        monitor.checkNow();

        assertEquals(0, handledCount.get());
    }

    @Test
    void shouldInvokeHandlerForEachLeaseExactlyOncePerCheck() {
        WorkerLease lease = createLease();

        AtomicInteger handledCount = new AtomicInteger();

        WorkerLeaseExpirationMonitor monitor =
                new WorkerLeaseExpirationMonitor(
                        () -> List.of(lease),
                        ignored -> handledCount.incrementAndGet(),
                        1000
                );

        monitor.checkNow();
        monitor.checkNow();

        assertEquals(2, handledCount.get());
    }

    @Test
    void shouldRejectNonPositiveCheckInterval() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerLeaseExpirationMonitor(
                        List::of,
                        ignored -> {
                        },
                        0
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerLeaseExpirationMonitor(
                        List::of,
                        ignored -> {
                        },
                        -1
                )
        );
    }

    @Test
    void shouldStartScheduledChecksAndClose() throws Exception {
        CountDownLatch checkCompleted = new CountDownLatch(1);

        WorkerLeaseExpirationMonitor monitor =
                new WorkerLeaseExpirationMonitor(
                        List::of,
                        ignored -> {
                        },
                        100
                ) {
                    @Override
                    public void checkNow() {
                        checkCompleted.countDown();
                    }
                };

        monitor.start();

        assertTrue(monitor.isRunning());

        assertTrue(
                checkCompleted.await(2, TimeUnit.SECONDS),
                "Scheduled monitor should execute its check"
        );

        monitor.close();

        assertFalse(monitor.isRunning());
    }

    @Test
    void shouldAllowCloseBeforeStart() {
        WorkerLeaseExpirationMonitor monitor =
                new WorkerLeaseExpirationMonitor(
                        List::of,
                        ignored -> {
                        },
                        1000
                );

        assertDoesNotThrow(monitor::close);
        assertFalse(monitor.isRunning());
    }

    private WorkerLease createLease() {
        Instant now = Instant.now();

        return WorkerLease.acquire(
                UUID.randomUUID(),
                UUID.randomUUID(),
                now,
                Duration.ofSeconds(30)
        );
    }
}

