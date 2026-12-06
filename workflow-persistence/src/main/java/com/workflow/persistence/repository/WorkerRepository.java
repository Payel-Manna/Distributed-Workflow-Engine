
package com.workflow.persistence.repository;

import com.workflow.persistence.model.WorkerData;
import java.sql.Connection;

import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface WorkerRepository {

    void save(WorkerData worker) throws SQLException;

    Optional<WorkerData> findById(UUID workerId) throws SQLException;

    Optional<WorkerData> findByIdForUpdate(
        Connection connection,
        UUID workerId
) throws SQLException;

    List<WorkerData> findAllActive() throws SQLException;

    boolean update(
            WorkerData worker,
            long expectedVersion
    ) throws SQLException;
}
