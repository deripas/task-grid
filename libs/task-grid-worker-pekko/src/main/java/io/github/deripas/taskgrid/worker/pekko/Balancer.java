package io.github.deripas.taskgrid.worker.pekko;

import java.util.Collection;

/**
 * Balance of the sessions of a kind over the nodes, for the pool of one node: move one of its sessions away when it
 * holds at least two more than the node with the fewest. Only the nodes known to take sessions count (the caller
 * passes them: up, of the session role, with an entry in the directory of the kind).
 * <p>
 * A moved runner connects to a random node, so a move does not always help at once; when the fewest did not grow
 * since the last move - no progress (a node that runners cannot reach, a runner that lands on another crowded node) -
 * the moves back off: one in 2, 4, ... up to {@value #MAX_BACKOFF} rounds, until the spread is fine or the fewest grows.
 * Pure state: one call per round.
 */
final class Balancer {
    /**
     * Rounds between moves at most while they make no progress.
     */
    static final int MAX_BACKOFF = 16;

    private int backoff = 1;
    private int skip;
    /**
     * The fewest sessions of a node at the last move; -1 - no move since the spread was fine.
     */
    private int fewestAtMove = -1;

    /**
     * @param mine   open sessions of this node
     * @param others open sessions of each of the other nodes that take sessions
     * @return move one session away now
     */
    boolean move(int mine, Collection<Integer> others) {
        int fewest = mine;
        for (int sessions : others) {
            fewest = Math.min(fewest, sessions);
        }
        if (mine - fewest < 2) {
            backoff = 1;
            skip = 0;
            fewestAtMove = -1;
            return false;
        }
        if (skip > 0) {
            skip--;
            return false;
        }
        backoff = fewestAtMove >= 0 && fewest <= fewestAtMove
            ? Math.min(2 * backoff, MAX_BACKOFF)
            : 1;
        skip = backoff - 1;
        fewestAtMove = fewest;
        return true;
    }
}
