package io.github.deripas.taskgrid.boot.node.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;
import java.util.List;

/**
 * Settings {@code task-grid.node.*} of a task-grid node.
 *
 * @param grpc    the gRPC server of the node: runners, clients of the gateway
 * @param cluster the Pekko cluster of the nodes (one node is a cluster too)
 */
@ConfigurationProperties("task-grid.node")
public record NodeProperties(
    @DefaultValue Grpc grpc,
    @DefaultValue Cluster cluster
) {
    /**
     * The gRPC server of the node.
     *
     * @param port            0 - any free one
     * @param keepalive       HTTP/2 pings of the connections
     * @param connectionAge   age of the connections
     * @param shutdownTimeout wait for the server to terminate on stop
     */
    public record Grpc(
        @DefaultValue("9090") int port,
        @DefaultValue Keepalive keepalive,
        @DefaultValue ConnectionAge connectionAge,
        @DefaultValue("5s") Duration shutdownTimeout
    ) {
    }

    /**
     * HTTP/2 pings of the gRPC connections: a hung connection (open, nothing passes) is closed.
     *
     * @param time       ping a connection quiet this long; gRPC raises it to 10s at least
     * @param timeout    no answer to a ping this long - the connection is closed, its calls end
     * @param permitTime pings of a peer more often than this close its connection ({@code too_many_pings}): at most
     *                   the keepalive time of the runners ({@code NODE_KEEPALIVE_TIME}, 10s)
     */
    public record Keepalive(
        @DefaultValue("10s") Duration time,
        @DefaultValue("5s") Duration timeout,
        @DefaultValue("5s") Duration permitTime
    ) {
    }

    /**
     * Age of the gRPC connections: an old one is closed (GOAWAY) and its client reconnects, so long calls spread over
     * the nodes when the load balancer is per connection.
     *
     * @param max   a connection this old is closed; at least 1s (gRPC adds a jitter of +-10%)
     * @param grace its calls may go on this long after it, then they are cancelled
     */
    public record ConnectionAge(
        @DefaultValue("30m") Duration max,
        @DefaultValue("30s") Duration grace
    ) {
    }

    /**
     * The Pekko cluster of the nodes.
     *
     * @param name        of the actor system: the same on every node of the cluster, part of the addresses of its seed
     *                    nodes
     * @param host        address other nodes reach this one at (container or pod name)
     * @param port        of Pekko remoting; 0 - any free one
     * @param seedNodes   {@code host:port} of the nodes to join through, in the same order on every node; empty - this
     *                    node alone, allowed only with {@code min-members} 1
     * @param minMembers  nodes the cluster waits for before it starts (all of them: the shards are placed once, not
     *                    moved while it forms); later nodes may leave and join as usual
     * @param joinTimeout the node is not up in the cluster this long - the start fails, its supervisor restarts it
     */
    public record Cluster(
        @DefaultValue("task-grid") String name,
        @DefaultValue("127.0.0.1") String host,
        @DefaultValue("25520") int port,
        @DefaultValue List<String> seedNodes,
        @DefaultValue("1") int minMembers,
        @DefaultValue("60s") Duration joinTimeout
    ) {
        /**
         * Without seed nodes every replica joins itself and forms a cluster of its own; with {@code min-members}
         * above 1 that is a deployment of several nodes, which would then share one journal unaware of each other.
         */
        public Cluster {
            seedNodes = seedNodes == null
                ? List.of()
                : seedNodes.stream().map(String::trim).filter(s -> !s.isEmpty()).toList();
            if (minMembers < 1) {
                throw new IllegalArgumentException("task-grid.node.cluster.min-members: " + minMembers + ", want >= 1");
            }
            if (minMembers > 1 && seedNodes.isEmpty()) {
                throw new IllegalArgumentException("task-grid.node.cluster.seed-nodes is empty with min-members " + minMembers
                    + ": every node would form a cluster of its own; list the seed nodes (PEKKO_SEED_NODES)");
            }
        }
    }
}
