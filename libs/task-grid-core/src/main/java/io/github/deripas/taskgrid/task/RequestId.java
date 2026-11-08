package io.github.deripas.taskgrid.task;

import java.util.Objects;

/**
 * Who asked for a task and under which id of its own: a client (an integration, e.g. a service that processes pages),
 * one of its consumers (an instance of it, stable across restarts - e.g. the ordinal of a pod) and the id the client
 * gave the request. The key of idempotency - a retried submission with the same id is the same request - and the
 * address of the result. Several requests with the same payload are one task of the queue, done once.
 */
public record RequestId(
    ClientId client,
    ConsumerId consumer,
    ClientTaskId id
) {
    public RequestId {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(id, "id");
    }
}
