
package com.workflow.core.execution;

import java.util.Map;

public record TaskResult(Map<String, Object> outputs) {

    public TaskResult {
        outputs = Map.copyOf(outputs);
    }

    public static TaskResult of(Map<String, Object> outputs) {
        return new TaskResult(outputs);
    }

    public static TaskResult empty() {
        return new TaskResult(Map.of());
    }

    public Object get(String key) {
        return outputs.get(key);
    }

    public boolean contains(String key) {
        return outputs.containsKey(key);
    }
}