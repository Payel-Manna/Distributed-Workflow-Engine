
package com.workflow.worker.model;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class WorkerTest {

    private static final Instant REGISTERED_AT =
            Instant.parse("2026-12-06T10:00:00Z");

    @Test
    void shouldRegisterWorker() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        );

        assertNotNull(worker.id());
        assertEquals("worker-1", worker.workerName());
        assertEquals("localhost", worker.hostname());
        assertEquals(WorkerStatus.ACTIVE, worker.status());
        assertEquals(REGISTERED_AT, worker.registeredAt());
        assertEquals(REGISTERED_AT, worker.lastHeartbeatAt());
        assertEquals(0, worker.version());
    }

    @Test
    void shouldUpdateHeartbeatAndIncrementVersion() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        );

        Instant heartbeatAt = REGISTERED_AT.plusSeconds(10);

        Worker updated = worker.heartbeat(heartbeatAt);

        assertEquals(REGISTERED_AT, worker.lastHeartbeatAt());
        assertEquals(heartbeatAt, updated.lastHeartbeatAt());
        assertEquals(1, updated.version());
        assertEquals(worker.id(), updated.id());
        assertEquals(WorkerStatus.ACTIVE, updated.status());
    }

    @Test
    void shouldRejectHeartbeatThatMovesBackwards() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> worker.heartbeat(REGISTERED_AT.minusSeconds(1))
        );
    }

    @Test
    void shouldReportWorkerHealthyWithinTimeout() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        );

        WorkerHealth health = worker.healthAt(
                REGISTERED_AT.plusSeconds(20),
                Duration.ofSeconds(30)
        );

        assertEquals(WorkerHealth.HEALTHY, health);
    }

    @Test
    void shouldReportWorkerUnhealthyAfterTimeout() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        );

        WorkerHealth health = worker.healthAt(
                REGISTERED_AT.plusSeconds(31),
                Duration.ofSeconds(30)
        );

        assertEquals(WorkerHealth.UNHEALTHY, health);
    }

    @Test
    void shouldTreatWorkerAsHealthyAtExactTimeoutBoundary() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        );

        WorkerHealth health = worker.healthAt(
                REGISTERED_AT.plusSeconds(30),
                Duration.ofSeconds(30)
        );

        assertEquals(WorkerHealth.HEALTHY, health);
    }

    @Test
    void shouldStopWorker() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        );

        Worker stopped = worker.stop();

        assertEquals(WorkerStatus.STOPPED, stopped.status());
        assertEquals(1, stopped.version());
        assertEquals(WorkerHealth.STOPPED,
                stopped.healthAt(
                        REGISTERED_AT.plusSeconds(100),
                        Duration.ofSeconds(30)
                ));
    }

    @Test
    void shouldRejectHeartbeatAfterWorkerStops() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        ).stop();

        assertThrows(
                IllegalStateException.class,
                () -> worker.heartbeat(REGISTERED_AT.plusSeconds(10))
        );
    }

    @Test
    void shouldNotIncrementVersionWhenAlreadyStopped() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                REGISTERED_AT
        ).stop();

        Worker stoppedAgain = worker.stop();

        assertEquals(worker.version(), stoppedAgain.version());
        assertEquals(WorkerStatus.STOPPED, stoppedAgain.status());
    }
}
