package io.github.deripas.taskgrid.task;

import java.util.Objects;

/**
 * One consumer of the results of a client: an instance of it, stable across restarts (e.g. the ordinal of a pod),
 * or a node of task-grid that waits for the results of its callers. Its box holds its results ({@link RequestId}).
 */
public record ConsumerId(String value) {
    public ConsumerId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("consumer id must be non-blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
