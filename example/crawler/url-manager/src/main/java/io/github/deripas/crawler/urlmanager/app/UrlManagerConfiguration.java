package io.github.deripas.crawler.urlmanager.app;

import com.datastax.oss.driver.api.core.CqlSession;
import io.github.deripas.crawler.urlmanager.amqp.RabbitRequests;
import io.github.deripas.crawler.urlmanager.api.FetchController;
import io.github.deripas.crawler.urlmanager.blob.S3BlobReader;
import io.github.deripas.crawler.urlmanager.config.UrlManagerProperties;
import io.github.deripas.crawler.urlmanager.fetch.BlobReader;
import io.github.deripas.crawler.urlmanager.fetch.FetchService;
import io.github.deripas.crawler.urlmanager.fetcher.ProtoPageCodec;
import io.github.deripas.crawler.urlmanager.protocol.FetchTaskCodec;
import io.github.deripas.crawler.urlmanager.protocol.Replies;
import io.github.deripas.taskgrid.boot.node.cluster.PekkoCluster;
import io.github.deripas.taskgrid.boot.node.cluster.PekkoConfigContributor;
import io.github.deripas.taskgrid.dispatch.Dispatcher;
import io.github.deripas.taskgrid.gateway.Gateway;
import io.github.deripas.taskgrid.gateway.MailboxSink;
import io.github.deripas.taskgrid.gateway.TaskCodec;
import io.github.deripas.taskgrid.gateway.amqp.Ack;
import io.github.deripas.taskgrid.gateway.amqp.AmqpGateway;
import io.github.deripas.taskgrid.gateway.amqp.AmqpSettings;
import io.github.deripas.taskgrid.gateway.grpc.GatewayService;
import io.github.deripas.taskgrid.mailbox.Mailbox;
import io.github.deripas.taskgrid.mailbox.MailboxSettings;
import io.github.deripas.taskgrid.mailbox.pekko.PekkoMailbox;
import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.queue.pekko.PekkoTaskQueue;
import io.github.deripas.taskgrid.queue.store.TaskStore;
import io.github.deripas.taskgrid.store.cql.CqlTaskStore;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.worker.pekko.PekkoRemoteWorker;
import io.github.deripas.taskgrid.worker.remote.grpc.NodeService;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import org.apache.pekko.stream.connectors.cassandra.javadsl.CassandraSessionRegistry;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Assembly: settings -> task-grid node (queue with crawl-delay, dispatcher, remote worker) and the mailbox -> adapters
 * -> fetch -> API (HTTP, gRPC; RabbitMQ when {@code url-manager.rabbit.enabled}).
 * <p>
 * Tasks and boxes are in the Pekko cluster of url-managers (one node is a cluster too), the journal and the waiting
 * tasks in ScyllaDB: a result finishes on the node of its partition and waits in its box, which any node reaches.
 * The actor system of the node, its gRPC server (for the {@code BindableService} beans here) and the pool metrics are
 * of the node starter ({@code task-grid.node.*}).
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(UrlManagerProperties.class)
public class UrlManagerConfiguration {
    /**
     * Slots of a lane of a host in one partition of ScyllaDB.
     */
    private static final int BUCKET_SIZE = 1000;
    /**
     * The journal plugin: its session, its keyspace and its profile (consistency) serve the task store too.
     */
    private static final String JOURNAL = "pekko.persistence.cassandra";
    private static final String JOURNAL_PROFILE = "pekko-persistence-cassandra-profile";

    /**
     * The driver of the journal and the task store: its contact points depend on the deployment.
     */
    @Bean
    PekkoConfigContributor journalConfig(UrlManagerProperties properties) {
        final UrlManagerProperties.Journal journal = properties.journal();
        return () -> Map.of(
            "datastax-java-driver.basic.contact-points", journal.contactPoints(),
            "datastax-java-driver.basic.load-balancing-policy.local-datacenter", journal.datacenter());
    }

    @Bean
    PekkoTaskQueue taskQueue(
        PekkoCluster cluster,
        UrlManagerProperties properties,
        TaskStore store
    ) {
        return PekkoTaskQueue.start(cluster.system(), settings(properties), DelayPolicy.fixed(properties.crawlDelay()), store);
    }

    /**
     * The waiting fetches and their requests, next to the journal (cql/schema.cql); the journal keeps the light
     * events of the partitions only. Waits for ScyllaDB at start.
     */
    @Bean
    TaskStore taskStore(PekkoCluster cluster) {
        final CqlSession session = CassandraSessionRegistry.get(cluster.system()).sessionFor(JOURNAL).underlying()
            .toCompletableFuture().join();
        final String keyspace = cluster.system().settings().config().getString(JOURNAL + ".journal.keyspace");
        return CqlTaskStore.create(session, new CqlTaskStore.Settings(keyspace, BUCKET_SIZE, JOURNAL_PROFILE));
    }

    @Bean
    PekkoMailbox mailbox(PekkoCluster cluster, UrlManagerProperties properties) {
        return PekkoMailbox.start(cluster.system(), boxes(properties));
    }

    /**
     * The pools of the runners by kind on this node; a runner connects to any node, attempts go to the node of a
     * runner of their kind. The attempt timeout of the queue must outlast the longest wait and window of an attempt
     * in the pool, otherwise the queue could retry an attempt that may still run.
     */
    @Bean
    PekkoRemoteWorker remoteWorker(PekkoCluster cluster, UrlManagerProperties properties) {
        final RemoteSettings settings = RemoteSettings.DEFAULTS;
        settings.checkAttemptTimeout(properties.attemptTimeout());
        return PekkoRemoteWorker.start(cluster.system(), settings);
    }

    /**
     * The queue connected to the worker and the mailbox; before the node joins the
     * cluster, so that the partitions recovering here find them.
     */
    @Bean
    Node node(
        TaskQueue queue,
        PekkoRemoteWorker remote,
        Mailbox mailbox
    ) {
        queue.onResult(new MailboxSink(mailbox));
        Dispatcher.connect(queue, remote);
        return new Node(queue, remote);
    }

    /**
     * Sessions of the runners; {@code url-manager.node-id} names this node to a runner that moves away.
     */
    @Bean
    NodeService nodeService(Node node, UrlManagerProperties properties) {
        return new NodeService(node.remote(), properties.nodeId());
    }

    @Bean
    BlobReader blobReader(UrlManagerProperties properties) {
        final UrlManagerProperties.Blob blob = properties.blob();
        if (!blob.configured()) {
            return ref -> {
                throw new IOException("no blob storage configured, cannot read " + ref.location());
            };
        }
        return new S3BlobReader(s3(blob));
    }

    /**
     * A virtual thread per reply of the gateway being made (a page may be read from blob storage).
     */
    @Bean(destroyMethod = "shutdownNow")
    ExecutorService gatewayThreads() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    /**
     * Clients over gRPC ({@code taskgrid.gateway.v1.TaskGateway}, payloads of {@code crawler.urlmanager.v1}) on the
     * port of the node, always on (next to the runners); their results wait in the mailbox.
     */
    @Bean
    GatewayService gatewayService(
        Gateway gateway,
        TaskCodec codec,
        @Qualifier("gatewayThreads") ExecutorService gatewayThreads
    ) {
        return new GatewayService(gateway, codec, gatewayThreads);
    }

    /**
     * The entry of the clients: requests reserve their places in the boxes and go to the queue; a client waiting here
     * has its box of this node ({@code url-manager.node-id}).
     */
    @Bean
    Gateway gateway(
        Node node,
        Mailbox mailbox,
        UrlManagerProperties properties
    ) {
        return new Gateway(node.queue(), mailbox, new ConsumerId(properties.nodeId()));
    }

    /**
     * {@code crawler.urlmanager.v1} over every transport of the clients.
     */
    @Bean
    FetchTaskCodec fetchTaskCodec(FetchService service, UrlManagerProperties properties) {
        return new FetchTaskCodec(service, (int) properties.maxReplyBody().toBytes());
    }

    /**
     * {@code POST /fetch}: waits for its page through the box of this node.
     */
    @Bean
    FetchController fetchController(FetchService service, UrlManagerProperties properties) {
        return new FetchController(service, properties.defaultTimeout(), properties.maxTimeout());
    }

    @Bean
    FetchService fetchService(Gateway gateway, BlobReader blobs) {
        return new FetchService(gateway, new ProtoPageCodec(), blobs);
    }

    private static QueueSettings settings(UrlManagerProperties properties) {
        return new QueueSettings(properties.maxAttempts(), properties.attemptTimeout());
    }

    private static MailboxSettings boxes(UrlManagerProperties properties) {
        return new MailboxSettings(properties.boxLimit(), properties.resultTtl());
    }

    /**
     * Path-style addressing: SeaweedFS and MinIO serve buckets as paths.
     */
    private static S3Client s3(UrlManagerProperties.Blob blob) {
        final AwsCredentialsProvider credentials = blob.accessKey() == null || blob.accessKey().isBlank()
            ? DefaultCredentialsProvider.builder().build()
            : StaticCredentialsProvider.create(AwsBasicCredentials.create(blob.accessKey(), blob.secretKey()));
        return S3Client.builder()
            .endpointOverride(URI.create(blob.endpoint()))
            .region(Region.of(blob.region()))
            .forcePathStyle(true)
            .credentialsProvider(credentials)
            .httpClientBuilder(Apache5HttpClient.builder())
            .build();
    }

    /**
     * Requests over RabbitMQ ({@code crawler.urlmanager.v1}): the gateway of task-grid on its own connection, made by
     * the connection factory of Spring Boot ({@code spring.rabbitmq.*}); the way of handling is
     * {@code url-manager.rabbit.ack}.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnBooleanProperty("url-manager.rabbit.enabled")
    static class Rabbit {
        /**
         * A virtual thread per request in work and per reply.
         */
        @Bean(destroyMethod = "shutdownNow")
        ExecutorService fetchRequestThreads() {
            return Executors.newVirtualThreadPerTaskExecutor();
        }

        /**
         * Created with the node: after-submit registers its result callback before the node takes tasks.
         */
        @Bean
        AmqpGateway amqpGateway(
            CachingConnectionFactory connections,
            Node node,
            Gateway gateway,
            TaskCodec codec,
            @Qualifier("fetchRequestThreads") ExecutorService fetchRequestThreads,
            UrlManagerProperties properties
        ) {
            final UrlManagerProperties.Rabbit rabbit = properties.rabbit();
            final Ack ack = switch (rabbit.ack()) {
                case AFTER_REPLY -> Ack.AFTER_REPLY;
                case AFTER_SUBMIT -> Ack.AFTER_SUBMIT;
            };
            final AmqpSettings settings = new AmqpSettings(rabbit.queue(), rabbit.prefetch(), ack, properties.defaultTimeout(),
                Replies.CONTENT_TYPE);
            return new AmqpGateway(connections.getRabbitConnectionFactory().clone(), settings, node.queue(), gateway, codec,
                fetchRequestThreads);
        }

        @Bean
        RabbitRequests rabbitRequests(AmqpGateway amqpGateway) {
            return new RabbitRequests(amqpGateway);
        }
    }
}
