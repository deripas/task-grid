package io.github.deripas.taskgrid.worker.pekko;

import io.github.deripas.taskgrid.worker.remote.domain.Hrw;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import lombok.RequiredArgsConstructor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.random.RandomGenerator;

/**
 * Where an attempt of the queue goes, among the nodes not tried yet: with an affinity key at first the node of the best
 * runner by HRW over the directory and the sessions of this node, otherwise the better of two random nodes with sessions
 * by free credit. At most {@link RemoteSettings#PLACEMENTS} placements; the last one waits up to assign-timeout. Pure:
 * the pool of the node sends the offer.
 */
@RequiredArgsConstructor
final class Router {
    /**
     * The decision for an attempt.
     */
    sealed interface Route {
    }

    /**
     * No node with sessions yet (none in the cluster, or the directory has not come): wait on this node for one.
     */
    record Park() implements Route {
    }

    /**
     * Every node with sessions gave it back: wait in the pool of this node, the RETRY comes after assign-timeout.
     */
    record WaitHere() implements Route {
    }

    /**
     * Place the attempt on the node (maybe this one).
     *
     * @param node    the target node
     * @param last    the last placement: wait up to assign-timeout instead of giving it back
     * @param tried   the nodes tried, with this one
     * @param timeout how long an offer to another node waits for its answer
     */
    record To(
        String node,
        boolean last,
        Set<String> tried,
        Duration timeout
    ) implements Route {
    }

    /**
     * Address of this node.
     */
    private final String self;
    private final RemoteSettings settings;
    /**
     * An offer waits for its answer as long as the other pool may hold it plus this.
     */
    private final Duration askMargin;
    private final RandomGenerator random;

    /**
     * @param affinityKey  of the attempt; {@code null} - none
     * @param tried        the nodes that gave it back
     * @param ownWorkers   the workers of the open sessions of this node
     * @param ownFree      free credit of this node
     * @param directory    the other nodes
     */
    Route route(
        String affinityKey,
        Set<String> tried,
        Set<WorkerId> ownWorkers,
        long ownFree,
        Directory directory
    ) {
        final List<String> candidates = new ArrayList<>();
        if (!ownWorkers.isEmpty() && !tried.contains(self)) {
            candidates.add(self);
        }
        directory.withSessions().stream().filter(node -> !tried.contains(node)).forEach(candidates::add);
        if (candidates.isEmpty()) {
            return tried.isEmpty()
                ? new Park()
                : new WaitHere();
        }
        final String target = affinityKey != null && tried.isEmpty()
            ? nodeOfBest(affinityKey, ownWorkers, directory)
            : better(candidates, ownFree, directory);
        final boolean last = tried.size() + 1 >= RemoteSettings.PLACEMENTS || candidates.size() == 1;
        final Set<String> next = new HashSet<>(tried);
        next.add(target);
        final Duration timeout = (last ? settings.assignTimeout() : settings.offerHold(affinityKey != null)).plus(askMargin);
        return new To(target, last, Set.copyOf(next), timeout);
    }

    /**
     * The node of the best runner of the key over all the runners of the kind.
     */
    private String nodeOfBest(
        String affinityKey,
        Set<WorkerId> ownWorkers,
        Directory directory
    ) {
        final List<WorkerId> workers = new ArrayList<>(ownWorkers);
        workers.addAll(directory.workers());
        final WorkerId best = Hrw.best(affinityKey, workers);
        return ownWorkers.contains(best)
            ? self
            : directory.nodeOf(best);
    }

    /**
     * The better of two random candidates by free credit.
     */
    private String better(
        List<String> candidates,
        long ownFree,
        Directory directory
    ) {
        if (candidates.size() == 1) {
            return candidates.getFirst();
        }
        final int first = random.nextInt(candidates.size());
        final int second = (first + 1 + random.nextInt(candidates.size() - 1)) % candidates.size();
        final String a = candidates.get(first);
        final String b = candidates.get(second);
        return free(a, ownFree, directory) >= free(b, ownFree, directory)
            ? a
            : b;
    }

    private long free(
        String node,
        long ownFree,
        Directory directory
    ) {
        return node.equals(self)
            ? ownFree
            : directory.free(node);
    }
}
