package io.github.deripas.workerstand.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

/**
 * Settings {@code worker-stand.*}; defaults - {@code application.yaml}. The node itself (its gRPC server, the Pekko
 * cluster) - {@code task-grid.node.*} of the node starter.
 *
 * @param nodeId         this node among the nodes: the node a runner that moves away avoids
 * @param attemptTimeout no result of an attempt this long - its partition gets the next one, as a queue retries
 * @param runWithin      the limit of a handler call by kind (the fence of the pools); a kind not listed - 30 s
 * @param load           the load this node generates, by kind
 */
@ConfigurationProperties("worker-stand")
public record WorkerStandProperties(
    String nodeId,
    Duration attemptTimeout,
    Map<String, Duration> runWithin,
    Map<String, KindLoad> load
) {
    public WorkerStandProperties {
        runWithin = runWithin == null ? Map.of() : Map.copyOf(runWithin);
        load = load == null ? Map.of() : Map.copyOf(load);
    }

    /**
     * Load of a kind from this node.
     *
     * @param rate       attempts per second; 0 - none
     * @param partitions partitions (hosts) of the kind, at most one attempt of each in progress
     * @param affinity   the partition is the affinity key as well
     */
    public record KindLoad(
        double rate,
        int partitions,
        boolean affinity
    ) {
    }
}
