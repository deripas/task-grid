package io.github.deripas.workerstand.load;

import io.github.deripas.taskgrid.task.AttemptStatus;
import io.github.deripas.taskgrid.worker.Kind;

import java.time.Duration;

/**
 * What the generator sees, for metrics and the log: implemented by an adapter.
 */
public interface LoadEvents {
    /**
     * The pool sent the attempt to a runner or gave it up (then a RETRY result comes), or did not hear back (then the
     * attempt times out).
     */
    void accepted(Kind kind);

    /**
     * The worker did not take the attempt; no result comes.
     */
    void rejected(Kind kind, String reason);

    /**
     * No idle partition of the kind: the attempt is not made.
     */
    void skipped(Kind kind);

    /**
     * The result of an attempt this node made, the one in progress in its partition.
     *
     * @param latency from the attempt made to its result; null - the attempt has no time of its own
     */
    void result(
        Kind kind,
        AttemptStatus status,
        Duration latency
    );

    /**
     * The result of an attempt that is not in progress in its partition any more (a RETRY or a timeout came first).
     */
    void late(Kind kind, AttemptStatus status);

    /**
     * No result of the attempt within the attempt timeout: its partition is idle again.
     */
    void timedOut(Kind kind);
}
