package io.github.deripas.taskgrid.mailbox;

import java.time.Duration;
import java.util.Objects;

/**
 * Settings of the mailboxes.
 *
 * @param limit         requests of a box at once: submitted and not yet acknowledged by the consumer; a fuse against
 *                      a client that submits without taking its results, not a way to balance the load
 * @param ttl           a request of a box unchanged this long is dropped: a reservation that never reached the queue,
 *                      a result nobody takes; above the longest life of a task in the queue
 * @param subscriptions subscriptions of a box at once: instances of a consumer, connections of one instance overlapping
 *                      while it reconnects
 */
public record MailboxSettings(
    int limit,
    Duration ttl,
    int subscriptions
) {
    /**
     * Subscriptions of a box by default.
     */
    public static final int SUBSCRIPTIONS = 32;

    public MailboxSettings {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1: " + limit);
        }
        Objects.requireNonNull(ttl, "ttl");
        if (!ttl.isPositive()) {
            throw new IllegalArgumentException("ttl must be positive: " + ttl);
        }
        if (subscriptions < 1) {
            throw new IllegalArgumentException("subscriptions must be >= 1: " + subscriptions);
        }
    }

    /**
     * With {@link #SUBSCRIPTIONS} subscriptions of a box.
     */
    public MailboxSettings(int limit, Duration ttl) {
        this(limit, ttl, SUBSCRIPTIONS);
    }
}
