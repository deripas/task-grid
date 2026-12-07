package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.port.SessionChannel;
import lombok.RequiredArgsConstructor;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Session of a runner process and its credit.
 */
@RequiredArgsConstructor
final class Slot {
    final String sessionId;
    final Member member;
    final int capacity;
    final SessionChannel channel;
    /**
     * Waiting attempts where the session is the best candidate, and where it is just a candidate.
     */
    final Set<Waiting> primary = new LinkedHashSet<>();
    final Set<Waiting> secondary = new LinkedHashSet<>();
    /**
     * Attempts sent in the session; the runner allows up to limit.
     */
    long delivered;
    long limit;
    /**
     * A write to the channel failed: the session is closed after the current pass.
     */
    boolean failed;
    /**
     * The runner stops: no more attempts, the session ends with its last result.
     */
    boolean draining;

    WorkerId workerId() {
        return member.workerId;
    }

    /**
     * Takes attempts: neither failed nor draining.
     */
    boolean open() {
        return !failed && !draining;
    }

    /**
     * Credit not used yet; never above the capacity, whatever limit the runner sends.
     */
    long usable() {
        return open()
            ? Math.max(0, Math.min(limit - delivered, capacity))
            : 0;
    }
}
