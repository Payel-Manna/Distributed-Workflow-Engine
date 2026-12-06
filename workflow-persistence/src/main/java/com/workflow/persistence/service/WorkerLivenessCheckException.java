
package com.workflow.persistence.service;

public class WorkerLivenessCheckException extends RuntimeException {

    public WorkerLivenessCheckException(
            String message,
            Throwable cause
    ) {
        super(message, cause);
    }
}

