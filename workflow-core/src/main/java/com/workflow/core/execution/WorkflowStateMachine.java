package com.workflow.core.execution;

import java.util.EnumMap;
import java.util.Map;
import java.util.Set;

public class WorkflowStateMachine {

    private final Map<WorkflowStatus, Set<WorkflowStatus>> transitions;

    public WorkflowStateMachine() {
        Map<WorkflowStatus, Set<WorkflowStatus>> map =
                new EnumMap<>(WorkflowStatus.class);

        map.put(WorkflowStatus.CREATED,
                Set.of(WorkflowStatus.RUNNING));

        map.put(WorkflowStatus.RUNNING,
                Set.of(
                        WorkflowStatus.COMPLETED,
                        WorkflowStatus.FAILED
                ));

        map.put(WorkflowStatus.COMPLETED, Set.of());
        map.put(WorkflowStatus.FAILED, Set.of());

        this.transitions = Map.copyOf(map);
    }

    public WorkflowStatus transition(
            WorkflowStatus current,
            WorkflowStatus next
    ) {
        if (!transitions.get(current).contains(next)) {
            throw new IllegalStateException(
                    "Invalid workflow transition: "
                            + current + " -> " + next
            );
        }

        return next;
    }
}
