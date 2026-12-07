package io.github.deripas.taskgrid.worker.remote.settings;

import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.remote.domain.AttemptBounds;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Bounds of an attempt that has left the pool: an attempt never runs twice at the same time. An attempt written to a
 * channel runs at most until {@link #window} after that moment; until then it goes neither to another runner nor to
 * the queue as RETRY, unless its result comes. The window is the sum of:
 * <ul>
 *   <li>{@code transit} - an attempt written to a stream is received within this or never: the keepalive of the
 *   runner (time + timeout), which closes a connection without an answer to its ping and drops what comes after;</li>
 *   <li>{@code startWithin} - the runner does not call the handler later than this after receipt;</li>
 *   <li>{@code runWithin} - the runner cuts the call after this (per kind, or the default);</li>
 *   <li>{@code margin} - the rest: scheduling, clocks.</li>
 * </ul>
 *
 * @param transit         an attempt written to a stream is received within this, or never
 * @param startWithin     the handler is not called later than this after receipt
 * @param runWithin       the handler call is cut after this, for a kind without its own value
 * @param runWithinByKind the handler call is cut after this, by kind
 * @param margin          added to the window
 */
public record Fence(
    Duration transit,
    Duration startWithin,
    Duration runWithin,
    Map<Kind, Duration> runWithinByKind,
    Duration margin
) {
    public static final Fence DEFAULTS = new Fence(
        Duration.ofSeconds(15), Duration.ofSeconds(2), Duration.ofSeconds(30), Map.of(), Duration.ofSeconds(1));

    public Fence {
        Durations.positive(transit, "transit");
        Durations.positive(startWithin, "startWithin");
        Durations.positive(runWithin, "runWithin");
        runWithinByKind = Map.copyOf(Objects.requireNonNull(runWithinByKind, "runWithinByKind"));
        runWithinByKind.forEach((kind, value) -> Durations.positive(value, "runWithin of " + kind));
        Durations.notNegative(margin, "margin");
    }

    /**
     * The same with {@code value} as the limit of a call of the kind.
     */
    public Fence withRunWithin(Kind kind, Duration value) {
        final Map<Kind, Duration> byKind = new HashMap<>(runWithinByKind);
        byKind.put(kind, value);
        return new Fence(transit, startWithin, runWithin, byKind, margin);
    }

    /**
     * What the runner gets with an attempt of the kind.
     */
    public AttemptBounds bounds(Kind kind) {
        return new AttemptBounds(startWithin.toMillis(), runWithin(kind).toMillis());
    }

    /**
     * How long after it is written to a channel an attempt of the kind may still run.
     */
    public Duration window(Kind kind) {
        return transit.plus(startWithin).plus(runWithin(kind)).plus(margin);
    }

    /**
     * The longest window over all the kinds: what the attempt timeout of the queue must stay above.
     */
    public Duration longestWindow() {
        Duration longest = runWithin;
        for (Duration value : runWithinByKind.values()) {
            if (value.compareTo(longest) > 0) {
                longest = value;
            }
        }
        return transit.plus(startWithin).plus(longest).plus(margin);
    }

    private Duration runWithin(Kind kind) {
        return runWithinByKind.getOrDefault(kind, runWithin);
    }
}
