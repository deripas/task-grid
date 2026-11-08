package io.github.deripas.taskgrid.queue;

import java.util.Map;
import java.util.Objects;

/**
 * Key of a partition of the queue: the value of {@link TaskQueue#PARTITION_KEY} in the meta of a task (for crawling -
 * a host).
 */
public record PartitionKey(String value) {
    public PartitionKey {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("partition key must be non-blank");
        }
    }

    /**
     * The key in the meta of a task (or of a result); {@code null} - the task is independent.
     */
    public static PartitionKey of(Map<String, String> meta) {
        final String value = meta.get(TaskQueue.PARTITION_KEY);
        return value == null
            ? null
            : new PartitionKey(value);
    }

    @Override
    public String toString() {
        return value;
    }
}
