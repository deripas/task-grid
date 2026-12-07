package io.github.deripas.taskgrid.mailbox.box;

import io.github.deripas.taskgrid.mailbox.MailboxSettings;
import io.github.deripas.taskgrid.mailbox.Reservation;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.task.TaskResult;
import io.github.deripas.taskgrid.task.TaskStatus;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoxStateTest {
    private static final long TTL = 1_000;

    private final BoxState<String> box = new BoxState<>(new MailboxSettings(2, Duration.ofMillis(TTL), 2));

    @Test
    void reservesUpToTheLimitOfLiveRequests() {
        assertEquals(Reservation.NEW, box.reserve(id("a"), 0));
        box.reserved(id("a"), TTL);
        assertEquals(Reservation.PENDING, box.reserve(id("a"), 0));
        box.stored(id("b"), result(), TTL);
        assertEquals(Reservation.DONE, box.reserve(id("b"), 0));
        assertEquals(Reservation.FULL, box.reserve(id("c"), 0));

        assertEquals(Reservation.NEW, box.reserve(id("c"), TTL), "expired requests do not count");
        assertEquals(Reservation.NEW, box.reserve(id("a"), TTL), "an expired request is new");
    }

    @Test
    void releaseFreesAReservationOnly() {
        box.reserved(id("a"), TTL);
        box.stored(id("b"), result(), TTL);

        assertTrue(box.releasable(id("a")));
        assertFalse(box.releasable(id("b")));
        assertFalse(box.releasable(id("c")));
        assertEquals(List.of(id("b")), box.acknowledgeable(List.of(id("a"), id("b"), id("b"), id("c"))));
    }

    @Test
    void resultsGoInTheOrderOfTheBoxWithinTheDemand() {
        box.stored(id("a"), result(), TTL);
        box.stored(id("b"), result(), TTL);
        box.subscribe("s", 10, 1);

        assertEquals(List.of("s:a"), delivered(0));
        assertEquals(List.of(), delivered(0), "no demand");
        box.request("s", 5);
        assertEquals(List.of("s:b"), delivered(0));
        assertEquals(List.of(), delivered(0), "held results are not sent again");
    }

    @Test
    void subscriptionsShareTheResultsWithinTheirPrefetch() {
        box.subscribe("s1", 1, Long.MAX_VALUE);
        box.subscribe("s2", 1, Long.MAX_VALUE);
        box.stored(id("a"), result(), TTL);
        box.stored(id("b"), result(), TTL);
        box.stored(id("c"), result(), TTL);

        assertEquals(List.of("s1:a", "s2:b"), delivered(0));
        box.removed(List.of(id("b")));
        assertEquals(List.of("s2:c"), delivered(0));
    }

    @Test
    void resultPutAgainStaysWithItsHolder() {
        box.subscribe("s", 10, Long.MAX_VALUE);
        box.stored(id("a"), result(), TTL);
        assertEquals(List.of("s:a"), delivered(0));

        box.stored(id("a"), result(), 2 * TTL);
        assertEquals(List.of(), delivered(0));
    }

    @Test
    void endedSubscriptionFreesItsResultsInTheirPlaces() {
        box.stored(id("a"), result(), TTL);
        box.subscribe("s1", 1, Long.MAX_VALUE);
        assertEquals(List.of("s1:a"), delivered(0));
        box.stored(id("b"), result(), TTL);
        box.subscribe("s2", 1, 0);

        assertTrue(box.unsubscribe("s1"));
        assertFalse(box.unsubscribe("s1"));
        box.request("s2", 2);
        box.request("s1", 2);
        assertEquals(List.of("s2:a"), delivered(0), "a before b, within the prefetch");
    }

    @Test
    void knownSubscriptionStartsOverWithItsNewDemand() {
        box.stored(id("a"), result(), TTL);
        box.stored(id("b"), result(), TTL);
        box.subscribe("s", 10, 1);
        assertEquals(List.of("s:a"), delivered(0));

        assertTrue(box.subscribe("s", 10, 2));
        assertEquals(List.of("s:a", "s:b"), delivered(0));
        assertEquals(List.of(), delivered(0));
    }

    @Test
    void subscriptionAboveTheLimitIsRefused() {
        assertTrue(box.subscribe("s1", 1, 1));
        assertTrue(box.subscribe("s2", 1, 1));
        assertFalse(box.subscribe("s3", 1, 1));
        assertFalse(box.knows("s3"));
        assertTrue(box.subscribe("s1", 1, 1), "a known one starts over");
    }

    @Test
    void requestsExpireInTheOrderOfChange() {
        box.reserved(id("a"), TTL);
        box.stored(id("b"), result(), TTL + 10);
        assertEquals(TTL, box.nextExpiry());
        box.reserved(id("a"), TTL + 20);

        assertEquals(TTL + 10, box.nextExpiry());
        assertEquals(List.of(), box.expired(TTL));
        assertEquals(List.of(id("b")), box.expired(TTL + 10));
        box.subscribe("s", 10, Long.MAX_VALUE);
        assertEquals(List.of(), delivered(TTL + 10), "an expired result is not sent");

        box.removed(box.expired(TTL + 20));
        assertTrue(box.isEmpty());
        assertEquals(Long.MAX_VALUE, box.nextExpiry());
    }

    @Test
    void expiredResultFreesThePrefetchOfItsHolder() {
        box.subscribe("s", 1, Long.MAX_VALUE);
        box.stored(id("a"), result(), TTL);
        box.stored(id("b"), result(), TTL + 10);
        assertEquals(List.of("s:a"), delivered(0));

        box.removed(box.expired(TTL));
        assertEquals(List.of("s:b"), delivered(TTL));
    }

    @Test
    void restoresTheRequestsOfASnapshot() {
        box.reserved(id("a"), TTL);
        box.stored(id("b"), result(), TTL);
        final BoxState<String> restored = BoxState.restore(new MailboxSettings(2, Duration.ofMillis(TTL), 2), box.entries());

        assertEquals(box.entries(), restored.entries());
        restored.subscribe("s", 10, Long.MAX_VALUE);
        assertEquals(List.of("b"), restored.deliver(0).stream().map(d -> d.reply().id().value()).toList());
    }

    private List<String> delivered(long now) {
        return box.deliver(now).stream().map(d -> d.subscription() + ":" + d.reply().id().value()).toList();
    }

    private static ClientTaskId id(String value) {
        return new ClientTaskId(value);
    }

    private static TaskResult result() {
        return new TaskResult(new TaskId("work"), TaskStatus.DONE, null, null, Map.of());
    }
}
