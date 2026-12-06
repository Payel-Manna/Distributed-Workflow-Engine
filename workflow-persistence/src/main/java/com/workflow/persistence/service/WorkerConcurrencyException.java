
package com.workflow.persistence.service;

public class WorkerConcurrencyException extends RuntimeException {

    public WorkerConcurrencyException(String message) {
        super(message);
    }
}
