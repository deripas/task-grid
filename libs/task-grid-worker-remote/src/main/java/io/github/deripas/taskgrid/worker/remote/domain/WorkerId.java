package io.github.deripas.taskgrid.worker.remote.domain;

import java.util.Objects;

/**
 * Stable name of a runner (pod name): survives a restart of its process; its attempts in progress belong to it.
 */
public record WorkerId(String value) {
    public WorkerId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("worker id must be non-blank");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
