package io.github.deripas.taskgrid.queue.store;

import io.github.deripas.taskgrid.task.Task;

import java.util.Objects;

/**
 * A task in its slot.
 */
public record StoredTask(
    Slot slot,
    Task task
) {
    public StoredTask {
        Objects.requireNonNull(slot, "slot");
        Objects.requireNonNull(task, "task");
    }
}
