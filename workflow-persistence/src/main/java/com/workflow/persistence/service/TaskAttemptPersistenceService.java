
package com.workflow.persistence.service;

import com.workflow.core.state.TaskAttempt;
import com.workflow.persistence.mapper.TaskAttemptMapper;
import com.workflow.persistence.model.TaskAttemptData;
import com.workflow.persistence.repository.TaskAttemptRepository;

import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class TaskAttemptPersistenceService {

    private final TaskAttemptRepository repository;

    public TaskAttemptPersistenceService(
            TaskAttemptRepository repository
    ) {
        this.repository = Objects.requireNonNull(
                repository,
                "Repository cannot be null"
        );
    }

    public TaskAttemptHandle startAttempt(
            UUID taskExecutionId,
            String workerId,
            int attemptNumber
    ) throws SQLException {

        TaskAttempt attempt = TaskAttempt.start(attemptNumber);
        UUID attemptId = UUID.randomUUID();

        TaskAttemptData data = TaskAttemptMapper.toData(
                attemptId,
                taskExecutionId,
                workerId,
                attempt
        );

        repository.save(data);

        return new TaskAttemptHandle(
                attemptId,
                taskExecutionId,
                workerId,
                attempt
        );
    }

    public void completeAttempt(
            TaskAttemptHandle handle
    ) throws SQLException {

        TaskAttempt completed = handle.attempt().complete();

        TaskAttemptData data = TaskAttemptMapper.toData(
                handle.id(),
                handle.taskExecutionId(),
                handle.workerId(),
                completed
        );

        repository.update(data);
    }

    public void failAttempt(
            TaskAttemptHandle handle,
            String errorMessage
    ) throws SQLException {

        TaskAttempt failed = handle.attempt().fail(errorMessage);

        TaskAttemptData data = TaskAttemptMapper.toData(
                handle.id(),
                handle.taskExecutionId(),
                handle.workerId(),
                failed
        );

        repository.update(data);
    }

    public List<TaskAttempt> findByTaskExecutionId(
            UUID taskExecutionId
    ) throws SQLException {

        return repository.findByTaskExecutionId(taskExecutionId)
                .stream()
                .map(TaskAttemptMapper::toDomain)
                .toList();
    }

    public Optional<TaskAttempt> findByAttemptNumber(
            UUID taskExecutionId,
            int attemptNumber
    ) throws SQLException {

        return repository.findByTaskExecutionIdAndAttemptNumber(
                        taskExecutionId,
                        attemptNumber
                )
                .map(TaskAttemptMapper::toDomain);
    }
}
