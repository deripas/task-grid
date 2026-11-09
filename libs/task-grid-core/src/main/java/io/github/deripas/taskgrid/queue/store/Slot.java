package io.github.deripas.taskgrid.queue.store;

/**
 * Place of a waiting task in its partition: the lane (priority, {@code 0} - read first) and the number of the task in
 * the lane, from {@code 0} up, never reused.
 */
public record Slot(
    int lane,
    long seq
) {
    public Slot {
        if (lane < 0) {
            throw new IllegalArgumentException("lane must be >= 0: " + lane);
        }
        if (seq < 0) {
            throw new IllegalArgumentException("seq must be >= 0: " + seq);
        }
    }
}
