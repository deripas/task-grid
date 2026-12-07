package io.github.deripas.taskgrid.worker.pekko;

import io.github.deripas.taskgrid.worker.remote.domain.Hrw;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Where an attempt of the queue goes: parked without nodes with sessions, the node of the best runner of its key, the
 * better of two nodes by free credit, the tries and their timeouts, waiting here when every node gave it back.
 */
class RouterTest {
    private static final String SELF = "self";
    private static final Duration MARGIN = Duration.ofMillis(100);
    private static final RemoteSettings SETTINGS = RemoteSettings.DEFAULTS;

    private final Router router = new Router(SELF, SETTINGS, MARGIN, new SplittableRandom(3));
    private final Directory directory = new Directory(SELF);
    private final Map<String, NodePool.Entry> entries = new HashMap<>();

    @Test
    void noNodeWithSessionsParksThenWaitsHere() {
        node("empty", 5);
        assertInstanceOf(Router.Park.class, router.route(null, Set.of(), Set.of(), 0, directory));
        assertInstanceOf(Router.WaitHere.class, router.route(null, Set.of("a"), Set.of(), 0, directory));
    }

    @Test
    void keyGoesToTheNodeOfItsBestRunner() {
        node("a", 0, "wa");
        node("b", 0, "wb");
        final Set<WorkerId> own = Set.of(new WorkerId("ws"));
        for (int i = 0; i < 20; i++) {
            final String key = "key-" + i;
            final WorkerId best = Hrw.best(key, List.of(new WorkerId("wa"), new WorkerId("wb"), new WorkerId("ws")));
            final String expected = switch (best.value()) {
                case "wa" -> "a";
                case "wb" -> "b";
                default -> SELF;
            };
            assertEquals(expected, to(router.route(key, Set.of(), own, 0, directory)).node(), key);
        }
    }

    @Test
    void withoutAKeyTheNodeWithMoreFreeCredit() {
        node("a", 1, "wa");
        node("b", 9, "wb");
        for (int i = 0; i < 10; i++) {
            assertEquals("b", to(router.route(null, Set.of(), Set.of(), 0, directory)).node());
        }
        final Set<String> chosen = new HashSet<>();
        for (int i = 0; i < 30; i++) {
            chosen.add(to(router.route(null, Set.of(), Set.of(new WorkerId("ws")), 50, directory)).node());
        }
        assertEquals(Set.of(SELF, "b"), chosen, "of two random nodes the better one: never the one with the least");
    }

    /**
     * Each offer lowers free credit of its node until the next entry: the offers spread.
     */
    @Test
    void offersLowerFreeCredit() {
        node("a", 3, "wa");
        node("b", 3, "wb");
        int toA = 0;
        for (int i = 0; i < 6; i++) {
            final Router.To to = to(router.route(null, Set.of(), Set.of(), 0, directory));
            directory.offered(to.node());
            toA += to.node().equals("a") ? 1 : 0;
        }
        assertEquals(3, toA);
    }

    @Test
    void triesAreBoundedAndTheLastWaitsUpToAssignTimeout() {
        node("a", 1, "wa");
        node("b", 1, "wb");
        node("c", 1, "wc");
        node("d", 1, "wd");
        final Router.To first = to(router.route(null, Set.of(), Set.of(), 0, directory));
        assertFalse(first.last());
        assertEquals(SETTINGS.offerHold(false).plus(MARGIN), first.timeout());
        final Router.To second = to(router.route(null, first.tried(), Set.of(), 0, directory));
        assertFalse(second.last());
        assertFalse(first.tried().contains(second.node()), "another node");
        final Router.To third = to(router.route("k", second.tried(), Set.of(), 0, directory));
        assertTrue(third.last(), "the last of " + RemoteSettings.PLACEMENTS);
        assertEquals(SETTINGS.assignTimeout().plus(MARGIN), third.timeout());
        assertEquals(3, third.tried().size());
    }

    @Test
    void theOnlyCandidateIsTheLast() {
        node("a", 1, "wa");
        assertTrue(to(router.route("k", Set.of(), Set.of(), 0, directory)).last());
    }

    private void node(String node, long free, String... workers) {
        final List<NodePool.Runner> sessions = Arrays.stream(workers).map(w -> new NodePool.Runner(new WorkerId(w), 1)).toList();
        entries.put(node, new NodePool.Entry(null, sessions, free));
        directory.update(entries);
    }

    private static Router.To to(Router.Route route) {
        return assertInstanceOf(Router.To.class, route);
    }
}
