package com.workflow.core.execution;

@FunctionalInterface
public interface TaskHandler {

    TaskResult execute(TaskContext context) throws Exception;
}