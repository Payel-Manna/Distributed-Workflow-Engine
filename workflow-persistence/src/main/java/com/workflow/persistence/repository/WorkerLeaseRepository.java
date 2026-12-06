package com.workflow.persistence.repository;

import com.workflow.persistence.model.WorkerLeaseData;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface WorkerLeaseRepository {

    void save(WorkerLeaseData lease) throws SQLException;

    void save(
            Connection connection,
            WorkerLeaseData lease
    ) throws SQLException;

    Optional<WorkerLeaseData> findById(UUID leaseId)
            throws SQLException;

    Optional<WorkerLeaseData> findByIdForUpdate(
            Connection connection,
            UUID leaseId
    ) throws SQLException;

    Optional<WorkerLeaseData> findActiveByTaskExecutionId(
            UUID taskExecutionId
    ) throws SQLException;

    Optional<WorkerLeaseData> findActiveByTaskExecutionId(
            Connection connection,
            UUID taskExecutionId
    ) throws SQLException;

    List<WorkerLeaseData> findExpiredActive(Instant now)
            throws SQLException;

    boolean update(
            WorkerLeaseData lease,
            long expectedVersion
    ) throws SQLException;

    boolean update(
            Connection connection,
            WorkerLeaseData lease,
            long expectedVersion
    ) throws SQLException;
}