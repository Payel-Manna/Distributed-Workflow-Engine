package com.workflow.core.execution;

public enum WorkflowStatus {
    CREATED,
    RUNNING,
    PAUSING,
    PAUSED,
    CANCELLING,
    COMPLETED,
    FAILED,
    CANCELLED
}