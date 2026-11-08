package io.github.deripas.taskgrid.task;

import java.util.Objects;

/**
 * Identity of a task in the queue: the same id is done once, however many requests ask for it while it is there.
 * Usually the hash of the payload ({@link #of}), so that the same request of several clients is one task. Not the id
 * a client gives its request: that is {@link ClientTaskId}.
 */
public record TaskId(String value) {
    public TaskId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("task id must be non-blank");
        }
    }

    /**
     * The id of the payload: its hash.
     */
    public static TaskId of(Blob payload) {
        return new TaskId(payload.hash());
    }

    @Override
    public String toString() {
        return value;
    }
}
