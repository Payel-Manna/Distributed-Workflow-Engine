
package com.workflow.persistence.repository;

import com.workflow.persistence.model.TaskDependencyData;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

public interface TaskDependencyRepository {

    void saveAll(
            UUID workflowExecutionId,
            List<TaskDependencyData> dependencies
    ) throws SQLException;

    List<TaskDependencyData> findByWorkflowExecutionId(
            UUID workflowExecutionId
    ) throws SQLException;
}

