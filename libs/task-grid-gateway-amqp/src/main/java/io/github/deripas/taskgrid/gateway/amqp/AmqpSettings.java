package io.github.deripas.taskgrid.gateway.amqp;

import java.time.Duration;
import java.util.Objects;

/**
 * Settings of the gateway over RabbitMQ.
 *
 * @param queue        of the request messages (declared durable if absent)
 * @param prefetch     request messages in work at once: not acknowledged yet
 * @param ack          when a request is acknowledged
 * @param timeout      a request of {@link Ack#AFTER_REPLY} waits this long for its result, then gets a refusal
 * @param contentType  of the replies
 * @param requeueDelay the longest delay before a request that failed (the queue or the broker is down) goes back to
 *                     the broker: the delay doubles from {@link #FIRST_REQUEUE_DELAY} (or this, if shorter) with each
 *                     failure in a row - no redelivery loop while the store is down
 */
public record AmqpSettings(
    String queue,
    int prefetch,
    Ack ack,
    Duration timeout,
    String contentType,
    Duration requeueDelay
) {
    /**
     * The delay before a request goes back after the first failure in a row.
     */
    public static final Duration FIRST_REQUEUE_DELAY = Duration.ofMillis(100);
    public static final Duration DEFAULT_REQUEUE_DELAY = Duration.ofSeconds(5);

    public AmqpSettings {
        Objects.requireNonNull(queue, "queue");
        Objects.requireNonNull(ack, "ack");
        Objects.requireNonNull(contentType, "contentType");
        if (prefetch < 1) {
            throw new IllegalArgumentException("prefetch must be >= 1: " + prefetch);
        }
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be positive: " + timeout);
        }
        if (!requeueDelay.isPositive()) {
            throw new IllegalArgumentException("requeueDelay must be positive: " + requeueDelay);
        }
    }

    /**
     * With the {@link #DEFAULT_REQUEUE_DELAY}.
     */
    public AmqpSettings(
        String queue,
        int prefetch,
        Ack ack,
        Duration timeout,
        String contentType
    ) {
        this(queue, prefetch, ack, timeout, contentType, DEFAULT_REQUEUE_DELAY);
    }

    Backoff requeueBackoff() {
        return new Backoff(FIRST_REQUEUE_DELAY.compareTo(requeueDelay) < 0 ? FIRST_REQUEUE_DELAY : requeueDelay, requeueDelay);
    }
}
