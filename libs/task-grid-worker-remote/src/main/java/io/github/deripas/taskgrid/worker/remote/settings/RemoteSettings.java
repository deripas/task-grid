package io.github.deripas.taskgrid.worker.remote.settings;

import java.time.Duration;
import java.util.Objects;

/**
 * Settings of the remote worker.
 *
 * @param tick          how often waiting attempts widen their candidates and expire
 * @param affinityWait  an attempt with an affinity key waits this long for credit of the best runner by HRW,
 *                      then of the three best, after twice as long - of any
 * @param spreadWait    an attempt without an affinity key offered by another pool is held this long (plus place-wait)
 *                      for credit of any runner of the pool; credit of any runner takes it at once
 * @param assignTimeout no credit for this long - the attempt is reported as RETRY
 * @param placeWait     an attempt offered by another pool waits this long after it has all the sessions as candidates,
 *                      then it is given back
 * @param fence         how long an attempt given to a runner may run: until then it is not given to another one
 */
public record RemoteSettings(
    Duration tick,
    Duration affinityWait,
    Duration spreadWait,
    Duration assignTimeout,
    Duration placeWait,
    Fence fence
) {
    public static final RemoteSettings DEFAULTS = new RemoteSettings(
        Duration.ofMillis(10), Duration.ofMillis(200), Duration.ofMillis(20), Duration.ofSeconds(30), Duration.ofMillis(500),
        Fence.DEFAULTS);

    /**
     * Pools an attempt of the queue is offered to at most; the last one waits up to assign-timeout.
     */
    public static final int PLACEMENTS = 3;

    public RemoteSettings {
        Durations.positive(tick, "tick");
        Durations.positive(affinityWait, "affinityWait");
        Durations.positive(spreadWait, "spreadWait");
        Durations.positive(assignTimeout, "assignTimeout");
        Durations.positive(placeWait, "placeWait");
        Objects.requireNonNull(fence, "fence");
    }

    /**
     * The same with another fence.
     */
    public RemoteSettings withFence(Fence value) {
        return new RemoteSettings(tick, affinityWait, spreadWait, assignTimeout, placeWait, value);
    }

    /**
     * Age at which a waiting attempt has all the sessions of the pool as candidates.
     */
    public Duration widenedAfter(boolean keyed) {
        return keyed
            ? affinityWait.multipliedBy(2)
            : spreadWait;
    }

    /**
     * How long a pool holds an attempt offered by another one before it gives it back.
     */
    public Duration offerHold(boolean keyed) {
        return widenedAfter(keyed).plus(placeWait);
    }

    /**
     * The longest an attempt of the queue may stay with the worker before it is written to a runner or given up as a
     * RETRY: waiting on its node for a pool with sessions (assign-timeout), the offers given back on the way, waiting
     * in the last pool (assign-timeout).
     */
    public Duration longestWait() {
        final Duration hold = offerHold(true).compareTo(offerHold(false)) >= 0
            ? offerHold(true)
            : offerHold(false);
        return assignTimeout.multipliedBy(2).plus(hold.multipliedBy(PLACEMENTS - 1));
    }

    /**
     * Startup check of the queue that uses this worker (D43): its attempt timeout must stay above the longest time an
     * attempt may wait here plus the longest {@link Fence#window}, otherwise the queue hands out the next attempt of a
     * partition while the previous one may still wait or run - two at the same time.
     *
     * @throws IllegalArgumentException the attempt timeout is not above that bound
     */
    public void checkAttemptTimeout(Duration attemptTimeout) {
        Objects.requireNonNull(attemptTimeout, "attemptTimeout");
        final Duration bound = longestWait().plus(fence.longestWindow());
        if (attemptTimeout.compareTo(bound) <= 0) {
            throw new IllegalArgumentException("attempt timeout of the queue " + attemptTimeout + " must be above " + bound
                + " - the longest wait of an attempt in the remote worker (" + longestWait() + ") plus the longest fence window ("
                + fence.longestWindow() + "): otherwise an attempt may be retried while it still waits or runs");
        }
    }
}
