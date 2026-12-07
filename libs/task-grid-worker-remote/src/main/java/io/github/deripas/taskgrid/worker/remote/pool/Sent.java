package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.Attempt;

/**
 * An attempt given to a channel; it may run until {@code until} (epoch ms).
 */
record Sent(
    Attempt attempt,
    long until
) {
}
