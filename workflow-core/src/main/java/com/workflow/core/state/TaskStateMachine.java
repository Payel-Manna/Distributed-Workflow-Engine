package com.workflow.core.state;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public class TaskStateMachine {

    private static final Map<TaskStatus, Set<TaskStatus>> ALLOWED_TRANSITIONS;

    static {
        Map<TaskStatus, Set<TaskStatus>> transitions =
                new EnumMap<>(TaskStatus.class);

        transitions.put(
                TaskStatus.PENDING,
                EnumSet.of(TaskStatus.READY)
        );

        transitions.put(
                TaskStatus.READY,
                EnumSet.of(TaskStatus.RUNNING)
        );

        transitions.put(
                TaskStatus.RUNNING,
                EnumSet.of(TaskStatus.COMPLETED, TaskStatus.FAILED)
        );

        transitions.put(
                TaskStatus.COMPLETED,
                EnumSet.noneOf(TaskStatus.class)
        );

        transitions.put(
                TaskStatus.FAILED,
                EnumSet.noneOf(TaskStatus.class)
        );

        ALLOWED_TRANSITIONS = Map.copyOf(transitions);
    }

    public TaskStatus transition(
            TaskStatus current,
            TaskStatus next
    ) {

        Objects.requireNonNull(current, "Current status cannot be null");
        Objects.requireNonNull(next, "Next status cannot be null");

        Set<TaskStatus> allowed =
                ALLOWED_TRANSITIONS.get(current);

        if (!allowed.contains(next)) {
            throw new IllegalStateException(
                    "Invalid task transition: "
                            + current + " -> " + next
            );
        }

        return next;
    }

    public boolean canTransition(
            TaskStatus current,
            TaskStatus next
    ) {

        Objects.requireNonNull(current);
        Objects.requireNonNull(next);

        return ALLOWED_TRANSITIONS
                .get(current)
                .contains(next);
    }
}
