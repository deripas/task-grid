package io.github.deripas.taskgrid.worker.remote.domain;

import io.github.deripas.taskgrid.worker.Kind;

import java.util.Objects;

/**
 * Who opens a session with the node.
 *
 * @param workerId   stable name of the runner (pod name): survives a restart of the process
 * @param instanceId random value of the process, new on each start: another value under the same worker id - the
 *                   process was restarted and has lost its attempts in progress
 * @param kind       kind of tasks the handler executes
 * @param capacity   attempts the handler runs at once, 1..{@value #MAX_CAPACITY}
 */
public record RunnerHello(
    WorkerId workerId,
    String instanceId,
    Kind kind,
    int capacity
) {
    /**
     * Slots of one runner at most: keeps the sums of a pool (capacity, credit) far from overflow.
     */
    public static final int MAX_CAPACITY = 10_000;

    public RunnerHello {
        Objects.requireNonNull(workerId, "workerId");
        Objects.requireNonNull(instanceId, "instanceId");
        Objects.requireNonNull(kind, "kind");
        if (capacity < 1 || capacity > MAX_CAPACITY) {
            throw new IllegalArgumentException("capacity must be 1.." + MAX_CAPACITY + ": " + capacity);
        }
    }
}
