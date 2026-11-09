package io.github.deripas.taskgrid.queue.partition;

import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.task.TaskId;

/**
 * What happened to a partition: light events, without payloads and requests (those are in the
 * {@link io.github.deripas.taskgrid.queue.store.TaskStore}). Decisions are inside the events (slots, deadlines, the end
 * of the pause): replaying them gives the same state whatever the settings and the clock are by then. Results are not
 * here: a final result leaves the partition before its {@link Ended} is written.
 */
public sealed interface PartitionEvent {
    /**
     * The task is written into the slot at the end of its lane.
     *
     * @param from the slot it moved from to a lane of a higher priority; {@code null} - a new task
     */
    record Queued(
        TaskId taskId,
        Slot slot,
        Slot from
    ) implements PartitionEvent {
    }

    /**
     * The attempt is handed out; without a result by {@code deadline} (epoch ms) it counts as RETRY. Attempt 1 is
     * of the first waiting task, a later one - of the task in progress.
     */
    record Started(
        TaskId taskId,
        Slot slot,
        int attempt,
        long deadline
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
