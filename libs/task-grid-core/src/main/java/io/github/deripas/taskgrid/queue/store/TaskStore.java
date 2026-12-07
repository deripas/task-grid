package io.github.deripas.taskgrid.queue.store;

import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletionStage;

/**
 * The heavy part of a queue partition, kept apart from its event-sourced state: the waiting tasks with their payload
 * and meta, by slot, and the requests of each task. The state of the partition knows only the cursors of the lanes
 * (which slots wait) and the task in progress; it reads the head of a lane ahead, a few tasks at a time.
 * <p>
 * One partition is written by one engine at a time (its entity), so there are no concurrent writes of a partition.
 * Writes of the same data again are harmless: a slot or a request written again is overwritten.
 *
 * @see io.github.deripas.taskgrid.queue.partition.Partition
 */
public interface TaskStore {
    /**
     * Writes the task into the slot, over what may be there (left by a submission that did not complete).
     */
    CompletionStage<Void> put(
        PartitionKey partition,
        Slot slot,
        Task task
    );

    /**
     * Tasks of the lane with numbers in {@code [from, to)}, in order, at most {@code limit}; numbers without a task
     * (moved to another lane) are skipped.
     */
    CompletionStage<List<StoredTask>> read(
        PartitionKey partition,
        int lane,
        long from,
        long to,
        int limit
    );

    /**
     * Removes the task of the slot: it moved to another lane.
     */
    CompletionStage<Void> remove(PartitionKey partition, Slot slot);

    /**
     * The tasks of the lane with numbers in {@code [from, to)} are done and not read again: the store may drop them,
     * now or with the next range (by buckets).
     */
    CompletionStage<Void> release(
        PartitionKey partition,
        int lane,
        long from,
        long to
    );

    /**
     * The partition is empty: every slot of the lane below {@code to} is done (those from {@code from} on not released
     * yet). Unlike {@link #release}, the store drops them all at once, those a release deferred too (a partly done
     * bucket); slots from {@code to} on are not touched - a task written there later stays.
     */
    CompletionStage<Void> clear(
        PartitionKey partition,
        int lane,
        long from,
        long to
    );

    /**
     * The requests written for the task, stale ones too.
     */
    CompletionStage<List<StoredRequest>> requests(PartitionKey partition, TaskId taskId);

    /**
     * Writes the requests of the task, over the same requests written before.
     */
    CompletionStage<Void> putRequests(
        PartitionKey partition,
        TaskId taskId,
        Collection<StoredRequest> requests
    );

    CompletionStage<Void> removeRequests(
        PartitionKey partition,
        TaskId taskId,
        Collection<RequestId> requests
    );
}
