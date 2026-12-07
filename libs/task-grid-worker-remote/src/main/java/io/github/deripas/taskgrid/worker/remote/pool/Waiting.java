package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Assignment;
import io.github.deripas.taskgrid.worker.Worker;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * An attempt waiting for credit.
 */
final class Waiting {
    final Attempt attempt;
    final CompletableFuture<Assignment> reply;
    final long since;
    /**
     * Affinity key; {@code null} - none.
     */
    final String key;
    /**
     * Offered by another pool: given back (rejected) on expiry instead of a RETRY.
     */
    final boolean giveBack;
    long expiresAt;
    /**
     * Sessions linked to the attempt, the best first (see {@link Placement}).
     */
    List<Slot> candidates = List.of();
    int level;

    Waiting(
        Attempt attempt,
        CompletableFuture<Assignment> reply,
        long since,
        long expiresAt,
        boolean giveBack
    ) {
        this.attempt = attempt;
        this.reply = reply;
        this.since = since;
        this.expiresAt = expiresAt;
        this.giveBack = giveBack;
        this.key = attempt.task().meta().get(Worker.AFFINITY_KEY);
    }

    TaskId taskId() {
        return attempt.task().id();
    }

    int number() {
        return attempt.number();
    }

    boolean keyed() {
        return key != null;
    }
}
