package io.github.deripas.taskgrid.worker.pekko;

import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import lombok.RequiredArgsConstructor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The directory of a kind as one node saw it last: the entries of the other nodes (their pools, open sessions and free
 * credit), the node of each worker. Free credit of a node is lowered by each offer sent to it until its next entry.
 * Pure state; the pool of the node feeds it with the changes of Distributed Data.
 */
@RequiredArgsConstructor
final class Directory {
    /**
     * Address of this node: its own entry is not kept here (the pool knows its sessions itself).
     */
    private final String self;
    private final Map<String, NodePool.Entry> nodes = new HashMap<>();
    private final Map<String, Long> free = new HashMap<>();
    private final Map<WorkerId, String> nodeOfWorker = new HashMap<>();

    /**
     * A new version of the directory: replaces what was known. Returns the entries of the other nodes.
     */
    Map<String, NodePool.Entry> update(Map<String, NodePool.Entry> entries) {
        nodes.clear();
        free.clear();
        nodeOfWorker.clear();
        entries.forEach((node, entry) -> {
            if (!node.equals(self)) {
                nodes.put(node, entry);
                free.put(node, entry.free());
                entry.sessions().forEach(runner -> nodeOfWorker.put(runner.workerId(), node));
            }
        });
        return Map.copyOf(nodes);
    }

    /**
     * The pool of the node is gone: its entry is dropped, if it is still the entry of that pool. {@code false} - not
     * there.
     */
    boolean drop(String node, Object pool) {
        final NodePool.Entry entry = nodes.get(node);
        if (entry == null || !Objects.equals(entry.pool(), pool)) {
            return false;
        }
        nodes.remove(node);
        free.remove(node);
        nodeOfWorker.values().removeIf(node::equals);
        return true;
    }

    /**
     * The entry of another node; {@code null} - none.
     */
    NodePool.Entry entry(String node) {
        return nodes.get(node);
    }

    /**
     * Other nodes with open sessions.
     */
    List<String> withSessions() {
        final List<String> result = new ArrayList<>();
        nodes.forEach((node, entry) -> {
            if (!entry.sessions().isEmpty()) {
                result.add(node);
            }
        });
        return result;
    }

    /**
     * The node of the worker by the directory; {@code null} - not there (its session is lost, or it is on this node).
     */
    String nodeOf(WorkerId workerId) {
        return nodeOfWorker.get(workerId);
    }

    /**
     * Workers with a session on the other nodes.
     */
    List<WorkerId> workers() {
        return List.copyOf(nodeOfWorker.keySet());
    }

    /**
     * Free credit of another node minus the offers sent to it since its entry.
     */
    long free(String node) {
        return free.getOrDefault(node, 0L);
    }

    /**
     * An offer is sent to the node: one credit less until its next entry.
     */
    void offered(String node) {
        free.merge(node, -1L, Long::sum);
    }

    /**
     * The entries of the other nodes.
     */
    List<NodePool.Entry> entries() {
        return List.copyOf(nodes.values());
    }
}
