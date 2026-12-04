package com.workflow.core.state;

import java.util.EnumMap;
import java.util.Map;
import java.util.Set;

public class TaskStateMachine {

    private final Map<TaskStatus, Set<TaskStatus>> transitions;

    public TaskStateMachine() {
        Map<TaskStatus, Set<TaskStatus>> map =
                new EnumMap<>(TaskStatus.class);

        map.put(TaskStatus.PENDING,
                Set.of(TaskStatus.READY, TaskStatus.BLOCKED));

        map.put(TaskStatus.READY,
        Set.of(
                TaskStatus.RUNNING,
                TaskStatus.FAILED,
                TaskStatus.BLOCKED
        ));

        map.put(TaskStatus.RUNNING,
                Set.of(TaskStatus.COMPLETED, TaskStatus.FAILED));

        map.put(TaskStatus.COMPLETED, Set.of());
        map.put(TaskStatus.FAILED, Set.of());
        map.put(TaskStatus.BLOCKED, Set.of());

        this.transitions = Map.copyOf(map);
    }

    public boolean canTransition(TaskStatus current, TaskStatus next) {
        return transitions.get(current).contains(next);
    }

    public TaskStatus transition(TaskStatus current, TaskStatus next) {
        if (!canTransition(current, next)) {
            throw new IllegalStateException(
                    "Invalid task transition: " + current + " -> " + next
            );
        }

        return next;
    }
}