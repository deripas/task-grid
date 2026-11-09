package io.github.deripas.taskgrid.queue.partition;

/**
 * Slots {@code [from, to)} of the lane are done: {@code TaskStore.release(partition, lane, from, to)}.
 */
public record Release(
    int lane,
    long from,
    long to
) {
}
