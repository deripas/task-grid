package io.github.deripas.taskgrid.gateway.amqp;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Delay before a request goes back to the broker after a failure (the queue or the broker is down): doubles from
 * {@code first} with each failure in a row up to {@code max}, back to {@code first} after a success. Shared by the
 * requests of a gateway - they fail together; while they wait, the prefetch of the consumer is taken by them, so the
 * broker sends no more: consumption pauses instead of a redelivery loop.
 */
final class Backoff {
    private final Duration first;
    private final Duration max;
    private final AtomicInteger failures = new AtomicInteger();

    Backoff(Duration first, Duration max) {
        if (!first.isPositive() || max.compareTo(first) < 0) {
            throw new IllegalArgumentException("backoff must be 0 < first <= max: " + first + ", " + max);
        }
        this.first = first;
        this.max = max;
    }

    /**
     * One more failure in a row: the delay before the request goes back.
     */
    Duration failed() {
        final int shift = Math.min(failures.getAndIncrement(), 30);
        final long delay = first.toMillis() << shift;
        return delay <= 0 || delay > max.toMillis()
            ? max
            : Duration.ofMillis(delay);
    }

    void succeeded() {
        failures.set(0);
    }
}
