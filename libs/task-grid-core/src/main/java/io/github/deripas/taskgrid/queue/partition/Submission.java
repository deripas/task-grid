package io.github.deripas.taskgrid.queue.partition;

import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.queue.store.StoredTask;
import io.github.deripas.taskgrid.task.RequestId;

import java.util.List;

/**
 * Decision of {@link Partition#submit}, carried out by the engine in this order: {@code stale} requests removed,
 * {@code put} written into the store, the events persisted and applied, {@link Partition#added} called with
 * {@code put}, {@code requests} written, the task of {@code moved} removed. A request is written only after its task
 * is in the journal: a request row of a slot that is waiting is always of the task in that slot.
 *
 * @param events   {@code Queued}, maybe {@code Started}; none - the request joins the task where it is
 * @param put      the task to write into its slot; {@code null} - it is there
 * @param moved    the slot the task left for a lane of a higher priority; {@code null} - none
 * @param requests to write: the new request; on a move - all the requests of the task, with the new slot
 * @param stale    requests of the task written for a slot that is gone, to remove
 */
public record Submission(
    List<PartitionEvent> events,
    StoredTask put,
    Slot moved,
    List<StoredRequest> requests,
    List<RequestId> stale
) {
    public static final Submission NONE = new Submission(List.of(), null, null, List.of(), List.of());

    public Submission {
        events = List.copyOf(events);
        requests = List.copyOf(requests);
        stale = List.copyOf(stale);
    }
}
