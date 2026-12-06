
package com.workflow.persistence.service;

import com.workflow.worker.model.Worker;
import com.workflow.worker.monitor.WorkerLivenessMonitor;

import java.sql.SQLException;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

public final class WorkerLivenessMonitorFactory {

    private WorkerLivenessMonitorFactory() {
    }

    public static WorkerLivenessMonitor create(
            WorkerRegistryService registryService,
            long checkIntervalMillis,
            Consumer<Worker> unhealthyWorkerHandler
    ) {
        return create(
                registryService,
                checkIntervalMillis,
                unhealthyWorkerHandler,
                Clock.systemUTC()
        );
    }

    public static WorkerLivenessMonitor create(
            WorkerRegistryService registryService,
            long checkIntervalMillis,
            Consumer<Worker> unhealthyWorkerHandler,
            Clock clock
    ) {
        Objects.requireNonNull(registryService);
        Objects.requireNonNull(clock);
        Objects.requireNonNull(unhealthyWorkerHandler);

        return new WorkerLivenessMonitor(
                () -> {
                    try {
                        return registryService.findUnhealthyWorkers(
                                clock.instant()
                        );
                    } catch (SQLException exception) {
                        throw new WorkerLivenessCheckException(
                                "Failed to check worker liveness",
                                exception
                        );
                    }
                },
                unhealthyWorkerHandler,
                checkIntervalMillis
        );
    }
}
