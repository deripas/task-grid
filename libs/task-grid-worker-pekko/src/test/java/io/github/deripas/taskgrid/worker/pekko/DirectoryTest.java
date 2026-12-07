package io.github.deripas.taskgrid.worker.pekko;

import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * This node's view of the directory of a kind: without its own entry, the node of each worker, free credit lowered by
 * the offers, an entry dropped only for the pool that is gone.
 */
class DirectoryTest {
    private final Directory directory = new Directory("self");

    @Test
    void keepsTheOtherNodesAndTheirWorkers() {
        directory.update(Map.of(
            "self", entry(5, "w0"),
            "a", entry(2, "w1", "w2"),
            "b", entry(0)));

        assertNull(directory.entry("self"));
        assertEquals(List.of("a"), directory.withSessions());
        assertEquals("a", directory.nodeOf(new WorkerId("w2")));
        assertNull(directory.nodeOf(new WorkerId("w0")), "own workers are known by the pool itself");
        assertEquals(2, directory.free("a"));
        directory.offered("a");
        assertEquals(1, directory.free("a"));
        assertEquals(0, directory.free("unknown"));
    }

    @Test
    void dropsTheEntryOfTheGonePoolOnly() {
        directory.update(Map.of("a", entry(2, "w1")));

        assertFalse(directory.drop("a", "another pool of the node"));
        assertTrue(directory.drop("a", null));
        assertNull(directory.entry("a"));
        assertNull(directory.nodeOf(new WorkerId("w1")));
        assertTrue(directory.workers().isEmpty());
    }

    /**
     * The pool is only compared: none here.
     */
    private static NodePool.Entry entry(long free, String... workers) {
        final List<NodePool.Runner> sessions = Arrays.stream(workers).map(w -> new NodePool.Runner(new WorkerId(w), 1)).toList();
        return new NodePool.Entry(null, sessions, free);
    }
}
