package io.github.deripas.taskgrid.task;

import java.util.Objects;

/**
 * A client of task-grid: an integration (e.g. a service that processes pages) or a transport of url-manager; its
 * instances are the consumers of its boxes ({@link RequestId}).
 */
public record ClientId(String value) {
    /**
     * Separates the client and the consumer in the key of a box; not allowed in a client id.
     */
    public static final char SEPARATOR = '/';

    public ClientId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank() || value.indexOf(SEPARATOR) >= 0) {
            throw new IllegalArgumentException("client id must be non-blank and without '" + SEPARATOR + "': " + value);
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
