package io.github.deripas.taskgrid.queue.partition;

import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.task.TaskId;

import java.util.List;

/**
 * Immutable copy of the state of a {@link Partition}: a snapshot of an event-sourced engine, so that recovery does not
 * replay the whole history of a key. Of a constant size: the waiting tasks are in the store, here - the cursors.
 * <p>
 * Fields added later are absent in older snapshots and read as {@code 0} / {@code null}: their javadoc says what that
 * means.
 *
 * @param lanes         cursors of the lanes, by priority
 * @param current       the task in progress or retrying after the pause; {@code null} - none
 * @param resumeAt      end of the pause, epoch ms
 * @param moved         the slot the last task moved to another lane left; its row may still be in the store (the
 *                      write removing it failed), so it is skipped when read; {@code null} - none
 * @param lastAttemptId the id of the last attempt handed out ({@link PartitionEvent.Started#id})
 */
public record PartitionSnapshot(
    List<Lane> lanes,
    Current current,
    long resumeAt,
    Slot moved,
    long lastAttemptId
) {
    public PartitionSnapshot {
        lanes = List.copyOf(lanes);
    }

    /**
     * Slots {@code [head, tail)} of a lane wait; a slot whose task moved to another lane waits empty.
     *
     * @param released slots below it are released in the store (a lower bound: releases after the snapshot are not
     *                 in it); {@code null} - not known (an older snapshot): released up to the head
     */
    public record Lane(
        long head,
        long tail,
        Long released
    ) {
    }

    /**
     * @param attempt   number of the attempt in progress or next
     * @param running   the attempt is handed out
     * @param deadline  of the attempt in progress, epoch ms
     * @param attemptId of the attempt in progress ({@link PartitionEvent.Started#id}); {@code 0} - an attempt without
     *                  an id (an older journal)
     */
    public record Current(
        TaskId taskId,
        Slot slot,
        int attempt,
        boolean running,
        long deadline,
        long attemptId
    ) {
    }
}
