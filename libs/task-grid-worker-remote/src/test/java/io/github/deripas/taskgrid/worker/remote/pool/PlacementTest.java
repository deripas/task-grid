package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Worker;
import io.github.deripas.taskgrid.worker.remote.domain.Hrw;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Which session takes a waiting attempt: the HRW top by level, its incremental upkeep when sessions come and go, the
 * order credit takes the attempts in, the spread of attempts without a key.
 */
class PlacementTest {
    private static final long T0 = 1_000;
    private static final RemoteSettings SETTINGS = RemoteSettings.DEFAULTS;
    private static final long WAIT = SETTINGS.affinityWait().toMillis();

    private final Placement placement = new Placement(SETTINGS, new SplittableRandom(7));
    private final List<Slot> slots = new ArrayList<>();
    private int tasks;

    @Test
    void levelsWidenTheTopByHrw() {
        for (int i = 0; i < 6; i++) {
            open("w" + i);
        }
        final Waiting w = waiting("key");
        placement.add(w, T0);
        assertEquals(ranked("key").subList(0, 1), w.candidates);
        assertSame(w, placement.next(w.candidates.getFirst()), "the best one has it as primary");

        assertFalse(placement.widen(w, T0 + WAIT - 1));
        assertTrue(placement.widen(w, T0 + WAIT));
        assertEquals(ranked("key").subList(0, 3), w.candidates);

        assertTrue(placement.widen(w, T0 + 2 * WAIT));
        assertEquals(List.of(), w.candidates, "any session takes it");
        slots.forEach(s -> assertSame(w, placement.next(s)));
    }

    /**
     * A new session takes the place of a worse candidate only; the attempts it does not enter keep their candidates.
     */
    @Test
    void aNewSessionEntersTheTopItBelongsTo() {
        open("w1");
        final Waiting w = waiting("key");
        placement.add(w, T0);
        for (int i = 2; i < 20; i++) {
            open("w" + i);
            assertEquals(ranked("key").subList(0, 1), w.candidates, "after w" + i);
        }
    }

    @Test
    void aSessionThatLeavesHandsItsAttemptsToTheNext() {
        for (int i = 0; i < 5; i++) {
            open("w" + i);
        }
        final Waiting w = waiting("key");
        final Waiting other = waiting(null);
        placement.add(w, T0);
        placement.add(other, T0);
        final Slot best = w.candidates.getFirst();

        assertEquals(List.of(w), placement.leave(best), "only the attempts linked to it");
        slots.remove(best);
        assertEquals(ranked("key").subList(0, 1), w.candidates);
        assertTrue(best.primary.isEmpty());
    }

    @Test
    void creditTakesPrimaryThenSecondaryThenAnyone() {
        final Slot a = open("a");
        open("b");
        open("c");
        open("d");
        final Waiting anyone = waiting(null);
        placement.add(anyone, T0);
        final String secondaryKey = keyWhere(a, 1);
        final Waiting secondary = waiting(secondaryKey);
        placement.add(secondary, T0 + WAIT);
        final Waiting primary = waiting(keyWhere(a, 0));
        placement.add(primary, T0);

        assertSame(primary, placement.next(a));
        placement.remove(primary);
        assertSame(secondary, placement.next(a));
        placement.remove(secondary);
        assertSame(anyone, placement.next(a));
        placement.remove(anyone);
        assertNull(placement.next(a));
    }

    @Test
    void keyedAttemptGoesToItsBestCandidateWithCredit() {
        for (int i = 0; i < 5; i++) {
            open("w" + i);
        }
        final Waiting w = waiting("key");
        placement.add(w, T0 + WAIT);
        assertNull(placement.choose(w), "no credit");
        final List<Slot> top = ranked("key");
        top.get(2).limit = 1;
        assertSame(top.get(2), placement.choose(w));
        top.get(1).limit = 1;
        assertSame(top.get(1), placement.choose(w));
        top.get(4).limit = 1;
        assertSame(top.get(1), placement.choose(w), "not a candidate at level 1");
    }

    /**
     * Without a key the better of two random sessions with credit: with two sessions they take turns.
     */
    @Test
    void attemptsWithoutAKeyTakeTurns() {
        final Slot a = open("a");
        final Slot b = open("b");
        open("c");
        a.limit = 10;
        b.limit = 10;
        for (int i = 0; i < 10; i++) {
            final Waiting w = waiting(null);
            placement.add(w, T0);
            final Slot s = placement.choose(w);
            placement.remove(w);
            s.delivered++;
        }
        assertEquals(5, a.delivered);
        assertEquals(5, b.delivered);
    }

    private Slot open(String workerId) {
        final Slot s = new Slot("s-" + workerId, new Member(new WorkerId(workerId), "i"), 10, null);
        slots.add(s);
        placement.open(s);
        return s;
    }

    private Waiting waiting(String key) {
        final Map<String, String> meta = key == null
            ? Map.of("kind", "k")
            : Map.of("kind", "k", Worker.AFFINITY_KEY, key);
        final Attempt attempt = new Attempt(new Task(new TaskId("t" + (++tasks)), Blob.of(new byte[0]), meta), 1);
        return new Waiting(attempt, new CompletableFuture<>(), T0, Long.MAX_VALUE, false);
    }

    /**
     * The open sessions by HRW for the key, the best first.
     */
    private List<Slot> ranked(String key) {
        return slots.stream()
            .sorted(Comparator.comparing((Slot s) -> Hrw.score(key, s.workerId()), Long::compareUnsigned).reversed())
            .toList();
    }

    /**
     * A key where the session is at that place of the ranking.
     */
    private String keyWhere(Slot s, int place) {
        for (int i = 0; ; i++) {
            if (ranked("k" + i).get(place) == s) {
                return "k" + i;
            }
        }
    }
}
