
package com.workflow.persistence.mapper;

import com.workflow.persistence.model.WorkerData;
import com.workflow.worker.model.Worker;
import com.workflow.worker.model.WorkerStatus;

public final class WorkerMapper {

    private WorkerMapper() {
    }

    public static WorkerData toData(Worker worker) {
        return new WorkerData(
                worker.id(),
                worker.workerName(),
                worker.hostname(),
                worker.status().name(),
                worker.registeredAt(),
                worker.lastHeartbeatAt(),
                worker.version()
        );
    }

    public static Worker toDomain(WorkerData data) {
        return new Worker(
                data.id(),
                data.workerName(),
                data.hostname(),
                WorkerStatus.valueOf(data.status()),
                data.registeredAt(),
                data.lastHeartbeatAt(),
                data.version()
        );
    }
}
