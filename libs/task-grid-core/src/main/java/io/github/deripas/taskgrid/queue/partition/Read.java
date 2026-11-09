package io.github.deripas.taskgrid.queue.partition;

/**
 * What the partition needs from the store before it can decide: {@code TaskStore.read(partition, lane, from, to,
 * limit)}, the result goes to {@link Partition#loaded}.
 *
 * @param current the task in progress (its slot), after a recovery; otherwise the head of the lane
 */
public record Read(
    int lane,
    long from,
    long to,
    int limit,
    boolean current
) {
}
