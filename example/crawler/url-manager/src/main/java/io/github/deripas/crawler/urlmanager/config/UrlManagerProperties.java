package io.github.deripas.crawler.urlmanager.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.List;

/**
 * Settings {@code url-manager.*}; defaults - {@code application.yaml}. The node itself (its gRPC server, the Pekko
 * cluster) - {@code task-grid.node.*} of the node starter.
 *
 * @param nodeId          this node among the url-managers: the consumer of its boxes in the mailbox (results of the
 *                        clients waiting here), the node a runner that moves away avoids
 * @param journal         the journal of the cluster and the task store: ScyllaDB / Cassandra
 * @param defaultTimeout  wait for a page when the client gives none
 * @param maxTimeout      upper bound of the timeout of a client
 * @param maxAttempts     attempts per fetch, including the first one
 * @param attemptTimeout  an attempt without a result this long is retried: the limit for a hung or lost attempt, above
 *                        {@code max-timeout} of a fetch
 * @param crawlDelay      pause of a host after a result before its next fetch
 * @param boxLimit        requests of a client in work at once, per box (client and node): submitted, result not taken
 *                        yet; more - refused as busy
 * @param resultTtl       how long a result nobody takes is kept in the mailbox
 * @param maxReplyBody    the largest body of a page in a reply of the gateways (gRPC, RabbitMQ): the reply is one
 *                        message held in memory; a larger page is refused ({@code CODE_FAILED}), {@code POST /fetch}
 *                        streams any page
 * @param rabbit          requests over RabbitMQ
 */
@ConfigurationProperties("url-manager")
public record UrlManagerProperties(
    String nodeId,
    Journal journal,
    Duration defaultTimeout,
    Duration maxTimeout,
    int maxAttempts,
    Duration attemptTimeout,
    Duration crawlDelay,
    int boxLimit,
    Duration resultTtl,
    DataSize maxReplyBody,
    Blob blob,
    Rabbit rabbit
) {
    /**
     * The journal of the Pekko cluster of url-managers and the task store.
     *
     * @param contactPoints {@code host:port} of ScyllaDB / Cassandra
     * @param datacenter    local datacenter of the driver; keyspaces and tables - {@code cql/schema.cql}
     */
    public record Journal(
        List<String> contactPoints,
        String datacenter
    ) {
    }

    /**
     * S3 storage of large results, the one the runners of the fetcher write to.
     *
     * @param endpoint  e.g. {@code http://seaweedfs:8333}; empty - no blob storage, large results cannot be read
     * @param accessKey empty - the default credentials of the AWS SDK (environment, profile, role)
     */
    public record Blob(
        String endpoint,
        String region,
        String accessKey,
        String secretKey
    ) {
        public boolean configured() {
            return endpoint != null && !endpoint.isBlank();
        }
    }

    /**
     * Request queue of RabbitMQ; the connection is {@code spring.rabbitmq.*}.
     *
     * @param enabled  consume the queue; off - only {@code POST /fetch} and gRPC
     * @param queue    durable queue of requests, declared on start if absent
     * @param ack      when a request is acknowledged
     * @param prefetch requests in work at once per instance, including those waiting for the crawl-delay of their
     *                 host
     */
    public record Rabbit(
        boolean enabled,
        String queue,
        Ack ack,
        int prefetch
    ) {
    }

    /**
     * When a request is acknowledged - which way of handling the queue gets.
     */
    public enum Ack {
        /**
         * After its reply is confirmed by the broker; the request waits for its page through the box of the node
         * that took it: a request of a stopped node stays in RabbitMQ and comes again.
         */
        AFTER_REPLY,

        /**
         * As soon as its task is queued (in the journal); the reply is sent by the result callback of the queue,
         * wherever the task finishes. The target way.
         */
        AFTER_SUBMIT
    }

    public UrlManagerProperties {
        if (defaultTimeout.compareTo(maxTimeout) > 0) {
            throw new IllegalArgumentException("default-timeout " + defaultTimeout + " above max-timeout " + maxTimeout);
        }
        if (maxReplyBody.toBytes() < 0 || maxReplyBody.toBytes() > Integer.MAX_VALUE - 1024) {
            throw new IllegalArgumentException("max-reply-body " + maxReplyBody + ", want 0..2GB");
        }
    }
}
