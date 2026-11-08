package io.github.deripas.taskgrid.worker;

import java.util.Map;
import java.util.Objects;

/**
 * Type of work: the value of {@link Worker#KIND} in the meta of a task; selects the handlers able to execute it.
 */
public record Kind(String value) {
    public Kind {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("kind must be non-blank");
        }
    }

    /**
     * The kind in the meta of a task; {@code null} - none.
     */
    public static Kind of(Map<String, String> meta) {
        final String value = meta.get(Worker.KIND);
        return value == null
            ? null
            : new Kind(value);
    }

    @Override
    public String toString() {
        return value;
    }
}
