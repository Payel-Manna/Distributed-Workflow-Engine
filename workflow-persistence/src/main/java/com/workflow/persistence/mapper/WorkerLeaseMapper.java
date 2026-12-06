
package com.workflow.persistence.mapper;

import com.workflow.persistence.model.WorkerLeaseData;
import com.workflow.worker.model.LeaseStatus;
import com.workflow.worker.model.WorkerLease;

public final class WorkerLeaseMapper {

    private WorkerLeaseMapper() {
    }

    public static WorkerLeaseData toData(WorkerLease lease) {
        return new WorkerLeaseData(
                lease.id(),
                lease.taskExecutionId(),
                lease.workerId(),
                lease.leaseToken(),
                lease.status().name(),
                lease.acquiredAt(),
                lease.lastRenewedAt(),
                lease.expiresAt(),
                lease.version()
        );
    }

    public static WorkerLease toDomain(WorkerLeaseData data) {
        return new WorkerLease(
                data.id(),
                data.taskExecutionId(),
                data.workerId(),
                data.leaseToken(),
                LeaseStatus.valueOf(data.status()),
                data.acquiredAt(),
                data.lastRenewedAt(),
                data.expiresAt(),
                data.version()
        );
    }
}
