package io.github.deripas.taskgrid.worker.pekko;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * When a session moves: a spread of two or more; moves that bring no progress back off.
 */
class BalancerTest {
    private final Balancer balancer = new Balancer();

    @Test
    void movesWhenTwoMoreThanTheFewest() {
        assertFalse(balancer.move(3, List.of(2, 3)), "a spread of one stays");
        assertTrue(balancer.move(4, List.of(2, 3)));
        assertFalse(balancer.move(1, List.of()), "no other node");
        assertTrue(balancer.move(2, List.of(0)));
    }

    @Test
    void movesEveryRoundWhileTheFewestGrows() {
        assertTrue(balancer.move(6, List.of(0)));
        assertTrue(balancer.move(5, List.of(1)));
        assertTrue(balancer.move(4, List.of(2)));
        assertFalse(balancer.move(3, List.of(3)));
    }

    /**
     * A node in the directory that runners cannot reach never gets the moved sessions: the moves back off up to one in
     * {@value Balancer#MAX_BACKOFF} rounds, and start again at once when the spread is fine.
     */
    @Test
    void movesWithoutProgressBackOff() {
        final List<Integer> rounds = new ArrayList<>();
        for (int round = 0; round < 64; round++) {
            if (balancer.move(5, List.of(0))) {
                rounds.add(round);
            }
        }
        assertEquals(List.of(0, 1, 3, 7, 15, 31, 47, 63), rounds);

        assertFalse(balancer.move(1, List.of(0)), "fine");
        assertTrue(balancer.move(5, List.of(0)), "after a fine spread at once");
    }
}
