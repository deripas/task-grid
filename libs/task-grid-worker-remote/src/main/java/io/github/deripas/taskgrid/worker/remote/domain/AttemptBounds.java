package io.github.deripas.taskgrid.worker.remote.domain;

/**
 * What the node tells the runner with an attempt, as durations: the runner measures them by its own monotonic clock
 * from receipt, its wall clock is not used.
 *
 * @param startWithinMs the handler is not called later than this after receipt (the result is "not started")
 * @param runWithinMs   the handler call is cut after this
 */
public record AttemptBounds(
    long startWithinMs,
    long runWithinMs
) {
}
