package com.workflow.messaging;

import java.util.List;

public interface TaskReadyPublisher {

    /** Returns only after the broker has accepted every event. */
    void publish(List<TaskReadyEvent> events) throws Exception;
}
