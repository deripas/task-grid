package io.github.deripas.taskgrid.queue.partition;

import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.task.TaskId;

import java.util.List;

/**
 * Immutable copy of the state of a {@link Partition}: a snapshot of an event-sourced engine, so that recovery does not
 * replay the whole history of a key. Of a constant size: the waiting tasks are in the store, here - the cursors.
 *
 * @param lanes    cursors of the lanes, by priority
 * @param current  the task in progress or retrying after the pause; {@code null} - none
 * @param resumeAt end of the pause, epoch ms
 */
public record PartitionSnapshot(
    List<Lane> lanes,
    Current current,
    long resumeAt
) {
    public PartitionSnapshot {
        lanes = List.copyOf(lanes);
    }

    /**
     * Slots {@code [head, tail)} of a lane wait; a slot whose task moved to another lane waits empty.
     */
    public record Lane(
        long head,
        long tail
    ) {
    }

    /**
     * @param attempt  number of the attempt in progress or next
     * @param running  the attempt is handed out
     * @param deadline of the attempt in progress, epoch ms
     */
    public record Current(
        TaskId taskId,
        Slot slot,
        int attempt,
        boolean running,
        long deadline
    ) {
    }
}
