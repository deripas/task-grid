package io.github.deripas.taskgrid.worker.remote.domain;

/**
 * Load of the runners of one kind as seen by this node: the signals for sizing a pool. Each node counts its own part,
 * the sum over the nodes is the pool.
 *
 * @param waiting  attempts waiting for a free slot: tasks stand idle because the pool is too small (scale up);
 *                 counted by the node where they wait
 * @param busy     attempts in progress in the runners with a session on this node
 * @param capacity slots of the runners with a session on this node; {@code busy / capacity} - utilization
 */
public record Load(
    int waiting,
    int busy,
    double capacity
) {
    public static final Load EMPTY = new Load(0, 0, 0);
}
