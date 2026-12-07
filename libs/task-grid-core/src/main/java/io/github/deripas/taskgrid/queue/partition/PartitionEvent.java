package io.github.deripas.taskgrid.queue.partition;

import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.task.TaskId;

/**
 * What happened to a partition: light events, without payloads and requests (those are in the
 * {@link io.github.deripas.taskgrid.queue.store.TaskStore}). Decisions are inside the events (slots, deadlines, the end
 * of the pause, attempt ids): replaying them gives the same state whatever the settings and the clock are by then.
 * Results are not here: a final result leaves the partition before its {@link Ended} is written.
 * <p>
 * Fields added later are absent in older journals and read as {@code 0} / {@code null}: their javadoc says what that
 * means.
 */
public sealed interface PartitionEvent {
    /**
     * The task is written into the slot at the end of its lane.
     *
     * @param from the slot it moved from to a lane of a higher priority; {@code null} - a new task
     * @param base {@code > 0} - the first event of a partition whose journal was erased: its slots start at this
     *             number in every lane ({@link Partition#base}), never reusing the numbers of the erased history;
     *             {@code 0} - none
     */
    record Queued(
        TaskId taskId,
        Slot slot,
        Slot from,
        long base
    ) implements PartitionEvent {
    }

    /**
     * The attempt is handed out; without a result by {@code deadline} (epoch ms) it counts as RETRY. Attempt 1 is
     * of the first waiting task, a later one - of the task in progress.
     *
     * @param attempt number of the attempt of the task, from 1
     * @param id      identity of the attempt in the partition, increasing, unique across the runs of a task
     *                ({@link io.github.deripas.taskgrid.queue.TaskQueue#ATTEMPT_ID}); {@code 0} - an attempt of
     *                an older journal, without one
     */
    record Started(
        TaskId taskId,
        Slot slot,
        int attempt,
        long deadline,
        long id
    ) implements PartitionEvent {
    }

    /**
     * The attempt in progress ended: {@code finished} - the task leaves the partition (its result is delivered),
     * otherwise its next attempt waits. The next attempt of the partition goes out not earlier than {@code resumeAt}
     * (epoch ms).
     */
    record Ended(
        TaskId taskId,
        int attempt,
        boolean finished,
        long resumeAt
    ) implements PartitionEvent {
    }
}
