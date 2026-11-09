package io.github.deripas.taskgrid.queue.store;

import io.github.deripas.taskgrid.task.Request;

import java.util.Objects;

/**
 * A request waiting for a task: the slot of the task when the request was written and the hash of its payload (an id
 * of a task with another payload is an error). A row whose slot is no longer waiting or in progress is stale: left
 * by a write that did not complete, it is ignored.
 */
public record StoredRequest(
    Request request,
    Slot slot,
    String payloadHash
) {
    public StoredRequest {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(slot, "slot");
        Objects.requireNonNull(payloadHash, "payloadHash");
    }
}
