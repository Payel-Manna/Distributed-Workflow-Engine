
package com.workflow.worker.monitor;

import com.workflow.worker.model.Worker;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class WorkerLivenessMonitorTest {

    @Test
    void shouldDetectUnhealthyWorkers() {
        Worker worker = Worker.register(
                "worker-1",
                "localhost",
                Instant.now()
        );

        List<Worker> detected = new CopyOnWriteArrayList<>();

        WorkerLivenessMonitor monitor =
                new WorkerLivenessMonitor(
                        () -> List.of(worker),
                        detected::add,
                        1000
                );

        monitor.checkNow();

        assertEquals(1, detected.size());
        assertEquals(worker.id(), detected.get(0).id());

        monitor.close();
    }

    @Test
    void shouldStartAndStopMonitor() throws Exception {
        WorkerLivenessMonitor monitor =
                new WorkerLivenessMonitor(
                        List::of,
                        worker -> {},
                        100
                );

        monitor.start();

        assertTrue(monitor.isRunning());

        monitor.close();

        assertFalse(monitor.isRunning());
    }

    @Test
    void shouldRejectInvalidCheckInterval() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerLivenessMonitor(
                        List::of,
                        worker -> {},
                        0
                )
        );
    }

    @Test
    void shouldRejectStartingMonitorTwice() {
        WorkerLivenessMonitor monitor =
                new WorkerLivenessMonitor(
                        List::of,
                        worker -> {},
                        100
                );

        try {
            monitor.start();

            assertThrows(
                    IllegalStateException.class,
                    monitor::start
            );
        } finally {
            monitor.close();
        }
    }
}
