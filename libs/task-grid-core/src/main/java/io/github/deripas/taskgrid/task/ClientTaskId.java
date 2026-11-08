package io.github.deripas.taskgrid.task;

import java.util.Objects;

/**
 * The id a client gives its request, unique among the requests of its box ({@link RequestId}): the key of idempotency
 * of the client and the key of its result in the box. Not the id of the task in the queue ({@link TaskId}): requests
 * of several clients with the same payload are one task.
 */
public record ClientTaskId(String value) {
    public ClientTaskId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("client task id must be non-blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
