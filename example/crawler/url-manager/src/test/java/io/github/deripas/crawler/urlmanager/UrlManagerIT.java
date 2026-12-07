package io.github.deripas.crawler.urlmanager;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import io.github.deripas.crawler.fetcher.grpc.FetcherService;
import io.github.deripas.crawler.fetcher.http.ApacheFetcher;
import io.github.deripas.crawler.urlmanager.api.FetchController;
import io.github.deripas.crawler.urlmanager.app.UrlManagerApplication;
import io.github.deripas.crawler.urlmanager.protocol.Replies;
import io.github.deripas.crawler.urlmanager.v1.FetchReply;
import io.github.deripas.crawler.urlmanager.v1.FetchRequest;
import io.github.deripas.crawler.urlmanager.v1.Refusal;
import io.github.deripas.taskgrid.gateway.grpc.v1.AckReply;
import io.github.deripas.taskgrid.gateway.grpc.v1.AckRequest;
import io.github.deripas.taskgrid.gateway.grpc.v1.Result;
import io.github.deripas.taskgrid.gateway.grpc.v1.SubmitRequest;
import io.github.deripas.taskgrid.gateway.grpc.v1.SubscribeRequest;
import io.github.deripas.taskgrid.gateway.grpc.v1.TaskGatewayGrpc;
import io.grpc.Context;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End to end: client -> url-manager (this JVM: Spring application, a cluster of one node, the journal in ScyllaDB)
 * -> runner (the real image) -> fetcher (this JVM) -> site (WireMock); every page goes through SeaweedFS
 * ({@code INLINE_MAX=0}: the persistent mailbox keeps references only). Requests come over HTTP, RabbitMQ and the gRPC
 * gateway. Needs Docker; run by {@code make it}.
 * <p>
 * One node runs at a time on the journal: the restart test replaces it with a node of its own on the same ports and
 * starts it again after.
 */
class UrlManagerIT {
    private static final Duration WAIT = Duration.ofSeconds(30);
    private static final int S3_PORT = 8333;
    private static final String BUCKET = "results";
    private static final String REQUESTS = "url-manager.fetch";
    private static final String SUBMIT_REQUESTS = "url-manager.fetch.after-submit";
    private static final int CQL_PORT = 9042;
    private static final Duration SLOW = Duration.ofMillis(300);
    private static final Duration CRAWL_DELAY = Duration.ofMillis(500);
    private static final ImageFromDockerfile RUNNER_IMAGE = new ImageFromDockerfile("task-grid/runner-it", false)
        .withDockerfile(Path.of(System.getProperty("runner.dir", "../../runner"), "Dockerfile"));
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static WireMockServer site;
    private static ExecutorService calls;
    private static ApacheFetcher fetcher;
    private static Server fetcherServer;
    private static Network network;
    private static GenericContainer<?> storage;
    private static GenericContainer<?> rabbit;
    private static GenericContainer<?> scylla;
    private static CachingConnectionFactory client;
    private static RabbitTemplate requests;
    private static ConfigurableApplicationContext urlManager;
    private static GenericContainer<?> runner;
    private static int grpcPort;
    private static int httpPort;

    @BeforeAll
    static void start() throws IOException, InterruptedException {
        site = new WireMockServer(options().dynamicPort());
        site.start();
        calls = Executors.newVirtualThreadPerTaskExecutor();
        fetcher = new ApacheFetcher(Duration.ofSeconds(2), Duration.ofSeconds(10), 100 << 20);
        fetcherServer = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
            .executor(calls)
            .addService(new FetcherService(fetcher))
            .build()
            .start();

        network = Network.newNetwork();
        storage = new GenericContainer<>("chrislusf/seaweedfs:4.48")
            .withCommand("server", "-s3", "-dir=/data", "-master.volumeSizeLimitMB=64", "-volume.max=0")
            .withNetwork(network)
            .withNetworkAliases("seaweedfs")
            .withExposedPorts(S3_PORT)
            .waitingFor(Wait.forListeningPorts(S3_PORT).withStartupTimeout(WAIT));
        storage.start();
        createBucket();
        rabbit = new GenericContainer<>("rabbitmq:4.3-alpine")
            .withExposedPorts(5672)
            .waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1).withStartupTimeout(WAIT));
        rabbit.start();
        scylla = new GenericContainer<>("scylladb/scylla:2026.3")
            .withCommand("--smp", "1", "--memory", "512M", "--overprovisioned", "1", "--developer-mode", "1")
            .withExposedPorts(CQL_PORT)
            .waitingFor(Wait.forLogMessage(".*(Starting listening for CQL clients|init - serving).*", 1)
                .withStartupTimeout(Duration.ofMinutes(3)));
        scylla.start();
        applySchema(scylla);

        grpcPort = freePort();
        httpPort = freePort();
        urlManager = startUrlManager(REQUESTS, "after-reply");
        runner = startRunner("fetcher-it");

        client = new CachingConnectionFactory(rabbit.getHost(), rabbit.getMappedPort(5672));
        requests = new RabbitTemplate(client);
        requests.setReplyTimeout(WAIT.toMillis());
    }

    @AfterAll
    static void stop() throws IOException, InterruptedException {
        client.destroy();
        runner.stop();
        urlManager.close();
        scylla.stop();
        rabbit.stop();
        fetcherServer.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        calls.shutdownNow();
        fetcher.close();
        site.stop();
        storage.stop();
        network.close();
    }

    @Test
    void pageOfTheSite() throws Exception {
        site.stubFor(get("/page").willReturn(aResponse()
            .withHeader("Content-Type", "text/html")
            .withBody("<html>hello</html>")));

        final HttpResponse<String> response = fetch("http://localhost:" + site.port() + "/page");

        assertEquals(200, response.statusCode(), response.body());
        assertEquals("200", response.headers().firstValue(FetchController.FETCH_STATUS).orElseThrow());
        assertEquals("text/html", response.headers().firstValue("Content-Type").orElseThrow());
        assertEquals("<html>hello</html>", response.body());
    }

    @Test
    void notFoundOfTheSiteIsAPage() throws Exception {
        site.stubFor(get("/missing").willReturn(aResponse().withStatus(404).withBody("no such page")));

        final HttpResponse<String> response = fetch("http://localhost:" + site.port() + "/missing");

        assertEquals(200, response.statusCode(), response.body());
        assertEquals("404", response.headers().firstValue(FetchController.FETCH_STATUS).orElseThrow());
        assertEquals("no such page", response.body());
    }

    @Test
    void unreachableSiteIsBadGateway() throws Exception {
        final HttpResponse<String> response = fetch("http://localhost:1/");

        assertEquals(502, response.statusCode(), response.body());
        assertTrue(response.body().contains("FailedPrecondition"), response.body());
    }

    /**
     * 8 MiB: above the inbound limit of the node - read back from SeaweedFS.
     */
    @Test
    void largePageGoesThroughBlobStorage() throws Exception {
        final String sitemap = sitemap(8 << 20);
        site.stubFor(get("/sitemap.xml").willReturn(aResponse().withHeader("Content-Type", "application/xml").withBody(sitemap)));

        final HttpResponse<String> response = fetch("http://localhost:" + site.port() + "/sitemap.xml");

        assertEquals(200, response.statusCode());
        assertEquals("application/xml", response.headers().firstValue("Content-Type").orElseThrow());
        assertEquals(String.valueOf(sitemap.length()), response.headers().firstValue("Content-Length").orElseThrow());
        assertEquals(sitemap, response.body());
        final HttpRequest list = HttpRequest.newBuilder(s3("/" + BUCKET + "?prefix=it/")).build();
        final String listing = HTTP.send(list, HttpResponse.BodyHandlers.ofString()).body();
        assertTrue(listing.contains("<Key>it/"), listing);
    }

    /**
     * Pages of one host are fetched one at a time, the next one not earlier than the crawl-delay after the previous
     * answer; another host does not wait for it ("localhost" and "127.0.0.1" are different hosts of the same WireMock).
     */
    @Test
    void fetchesOfAHostKeepTheCrawlDelay() throws Exception {
        site.stubFor(get(urlPathMatching("/slow/.*")).willReturn(aResponse().withFixedDelay((int) SLOW.toMillis()).withBody("slow")));
        final List<String> urls = List.of(
            "http://localhost:" + site.port() + "/slow/1",
            "http://localhost:" + site.port() + "/slow/2",
            "http://localhost:" + site.port() + "/slow/3",
            "http://127.0.0.1:" + site.port() + "/slow/other");

        final List<CompletableFuture<HttpResponse<String>>> responses = urls.stream()
            .map(url -> CompletableFuture.supplyAsync(() -> fetchUnchecked(url), calls))
            .toList();
        for (CompletableFuture<HttpResponse<String>> response : responses) {
            assertEquals(200, response.get(WAIT.toSeconds(), TimeUnit.SECONDS).statusCode());
        }

        final List<ServeEvent> local = served("/slow/", "localhost");
        assertEquals(3, local.size());
        for (int i = 1; i < local.size(); i++) {
            final long gap = started(local.get(i)) - started(local.get(i - 1));
            final long expected = SLOW.toMillis() + CRAWL_DELAY.toMillis();
            assertTrue(gap >= expected - 10, "fetch " + i + " of localhost started " + gap + " ms after the previous one");
        }
        final long other = started(served("/slow/other", "127.0.0.1").getFirst());
        final long last = started(local.getLast());
        assertTrue(other < last, "the other host waited for localhost");
    }

    @Test
    void pageOverRabbit() throws Exception {
        site.stubFor(get("/rabbit").willReturn(aResponse().withHeader("Content-Type", "text/html").withBody("<html>rabbit</html>")));

        final FetchReply reply = rabbitFetch("r-1", "http://127.0.0.1:" + site.port() + "/rabbit");

        assertEquals(200, reply.getPage().getStatus());
        assertEquals("<html>rabbit</html>", reply.getPage().getBody().toStringUtf8());
        assertTrue(reply.getPage().getHeadersList().stream().anyMatch(h -> h.getName().equalsIgnoreCase("Content-Type")));
    }

    /**
     * A client over the gRPC gateway on the port of the node: FetchRequest as the payload, FetchReply in the stream of
     * its box - a large page read from SeaweedFS too; acknowledged results do not come again.
     */
    @Test
    void pagesOverTheGateway() throws Exception {
        final String large = sitemap(1 << 20);
        site.stubFor(get("/gateway/page").willReturn(aResponse().withBody("<html>gateway</html>")));
        site.stubFor(get("/gateway/sitemap.xml").willReturn(aResponse().withBody(large)));
        final ManagedChannel channel = Grpc.newChannelBuilderForAddress("127.0.0.1", grpcPort, InsecureChannelCredentials.create())
            .build();
        try {
            final TaskGatewayGrpc.TaskGatewayBlockingStub gateway = TaskGatewayGrpc.newBlockingStub(channel);
            gatewaySubmit(gateway, "pagenator", "g-1", "http://127.0.0.1:" + site.port() + "/gateway/page");
            gatewaySubmit(gateway, "pagenator", "g-2", "http://127.0.0.1:" + site.port() + "/gateway/sitemap.xml");

            final Map<String, FetchReply> replies = new HashMap<>();
            final BlockingQueue<Result> stream = new LinkedBlockingQueue<>();
            final Context.CancellableContext subscription = Context.current().withCancellation();
            subscription.run(() -> TaskGatewayGrpc.newStub(channel).subscribe(
                SubscribeRequest.newBuilder().setClient("pagenator").setConsumer("0").setPrefetch(10).build(), collect(stream)));
            for (int i = 0; i < 2; i++) {
                final Result result = stream.poll(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertNotNull(result, "no result within " + WAIT);
                replies.put(result.getId(), FetchReply.parseFrom(result.getPayload()));
            }
            assertEquals("<html>gateway</html>", replies.get("g-1").getPage().getBody().toStringUtf8());
            assertEquals("g-2", replies.get("g-2").getRequestId());
            assertEquals(large, replies.get("g-2").getPage().getBody().toStringUtf8());

            final CompletableFuture<AckReply> acked = new CompletableFuture<>();
            final StreamObserver<AckRequest> acks = TaskGatewayGrpc.newStub(channel).ack(collect(acked));
            acks.onNext(AckRequest.newBuilder().setClient("pagenator").setConsumer("0").addIds("g-1").addIds("g-2").build());
            acks.onCompleted();
            acked.get(WAIT.toSeconds(), TimeUnit.SECONDS);
            subscription.cancel(null);

            final BlockingQueue<Result> again = new LinkedBlockingQueue<>();
            TaskGatewayGrpc.newStub(channel).subscribe(
                SubscribeRequest.newBuilder().setClient("pagenator").setConsumer("0").setPrefetch(10).build(), collect(again));
            assertNull(again.poll(500, TimeUnit.MILLISECONDS), "acknowledged results do not come again");
        } finally {
            channel.shutdownNow();
        }
    }

    /**
     * Read from SeaweedFS and sent in the reply as is, up to url-manager.max-reply-body (4MB).
     */
    @Test
    void largePageOverRabbit() throws Exception {
        final String sitemap = sitemap(3 << 20);
        site.stubFor(get("/rabbit/sitemap.xml").willReturn(aResponse().withBody(sitemap)));

        final FetchReply reply = rabbitFetch("r-2", "http://127.0.0.1:" + site.port() + "/rabbit/sitemap.xml");

        assertEquals(sitemap, reply.getPage().getBody().toStringUtf8());
    }

    /**
     * A reply is one message in memory: a page above url-manager.max-reply-body is refused, POST /fetch streams it.
     */
    @Test
    void pageAboveTheLimitOfAReplyIsRefusedOverRabbit() throws Exception {
        site.stubFor(get("/rabbit/huge.xml").willReturn(aResponse().withBody(sitemap(8 << 20))));

        final FetchReply reply = rabbitFetch("r-5", "http://127.0.0.1:" + site.port() + "/rabbit/huge.xml");

        assertEquals(Refusal.Code.CODE_FAILED, reply.getRefusal().getCode());
        assertTrue(reply.getRefusal().getMessage().contains("limit of a reply"), reply.getRefusal().getMessage());
    }

    /**
     * After-reply: the request stays unacknowledged in RabbitMQ until its reply is confirmed.
     */
    @Test
    void requestIsAcknowledgedOnlyAfterTheReply() throws Exception {
        site.stubFor(get("/rabbit/slow").willReturn(aResponse().withFixedDelay(1_500).withBody("slow")));

        final CompletableFuture<FetchReply> reply = CompletableFuture.supplyAsync(() -> {
            try {
                return rabbitFetch("r-4", "http://127.0.0.1:" + site.port() + "/rabbit/slow");
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }, calls);
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (unacknowledged() == 0 && !reply.isDone() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertEquals(1, unacknowledged(), "request in work is not held by the broker");

        assertEquals("slow", reply.get(WAIT.toSeconds(), TimeUnit.SECONDS).getPage().getBody().toStringUtf8());
        while (unacknowledged() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertEquals(0, unacknowledged());
    }

    @Test
    void badUrlOverRabbitIsRefused() throws Exception {
        final FetchReply reply = rabbitFetch("r-3", "ftp://example.com/");

        assertEquals(Refusal.Code.CODE_INVALID, reply.getRefusal().getCode());
    }

    /**
     * The target way, after-submit, survives a restart of url-manager: a request is acknowledged as soon as it is in
     * the journal and gets its reply from the result callback. A is fetched while the node stops, B waits behind it for
     * the crawl-delay of the host; a new node (the same ports, the same journal) recovers the partition, takes the
     * result of A the runner sends again, replies to A, then fetches B.
     */
    @Test
    void afterSubmitKeepsRequestsOverARestart() throws Exception {
        site.stubFor(get("/restart/a").willReturn(aResponse().withFixedDelay(3_000).withBody("page a")));
        site.stubFor(get("/restart/b").willReturn(aResponse().withBody("page b")));
        site.stubFor(get("/restart/c").willReturn(aResponse().withBody("page c")));
        urlManager.close();
        urlManager = startUrlManager(SUBMIT_REQUESTS, "after-submit");
        try {
            final String host = "http://127.0.0.1:" + site.port();
            final CompletableFuture<FetchReply> a = rabbitFetchAsync("s-a", host + "/restart/a");
            final CompletableFuture<FetchReply> b = rabbitFetchAsync("s-b", host + "/restart/b");
            final long deadline = System.nanoTime() + WAIT.toNanos();
            while (site.getAllServeEvents().stream().noneMatch(e -> e.getRequest().getUrl().equals("/restart/a"))
                || unacknowledged(SUBMIT_REQUESTS) > 0) {
                assertTrue(System.nanoTime() < deadline, "A not in work within " + WAIT);
                Thread.sleep(50);
            }
            assertFalse(a.isDone(), "acknowledged while the page is still fetched");
            // the same page asked for over the gateway joins the task of A
            final ManagedChannel channel = Grpc.newChannelBuilderForAddress("127.0.0.1", grpcPort, InsecureChannelCredentials.create())
                .build();
            final BlockingQueue<Result> results = new LinkedBlockingQueue<>();
            try {
                gatewaySubmit(TaskGatewayGrpc.newBlockingStub(channel), "restarted", "gs-a", host + "/restart/a");

                urlManager.close();
                urlManager = startUrlManager(SUBMIT_REQUESTS, "after-submit");

                assertEquals("page a", a.get(WAIT.toSeconds(), TimeUnit.SECONDS).getPage().getBody().toStringUtf8());
                assertEquals("page b", b.get(WAIT.toSeconds(), TimeUnit.SECONDS).getPage().getBody().toStringUtf8());
                TaskGatewayGrpc.newStub(channel).subscribe(
                    SubscribeRequest.newBuilder().setClient("restarted").setConsumer("0").setPrefetch(10).build(), collect(results));
                final Result result = results.poll(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertNotNull(result, "the result of the gateway request waits in its box over the restart");
                assertEquals("page a", FetchReply.parseFrom(result.getPayload()).getPage().getBody().toStringUtf8());
            } finally {
                channel.shutdownNow();
            }
            assertEquals(1, served("/restart/a", "127.0.0.1").size(), "A is fetched once: not again, not per request");
            assertEquals("page c", fetch(host + "/restart/c").body(), "POST /fetch after the restart");
        } finally {
            urlManager.close();
            urlManager = startUrlManager(REQUESTS, "after-reply");
        }
    }

    /**
     * {@code POST /fetch} with a URL nobody fetches: a problem of the client, not a page.
     */
    @Test
    void invalidUrlIsAProblem() throws Exception {
        final HttpResponse<String> response = fetch("ftp://example.com/");

        assertEquals(400, response.statusCode(), response.body());
        assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
    }

    /**
     * The runner of the fetch kind is in the load of the pool (for KEDA): the pool reports it to the node every second,
     * the gauges of a new kind appear within a second.
     */
    @Test
    void poolOfTheRunnerIsInTheMetrics() throws Exception {
        final HttpRequest scrape = HttpRequest.newBuilder(URI.create("http://localhost:" + httpPort + "/actuator/prometheus")).build();
        final String capacity = "task_grid_worker_capacity{kind=\"fetch\"} 4.0";
        final long deadline = System.nanoTime() + WAIT.toNanos();
        String metrics = HTTP.send(scrape, HttpResponse.BodyHandlers.ofString()).body();
        while (!metrics.contains(capacity) && System.nanoTime() < deadline) {
            Thread.sleep(100);
            metrics = HTTP.send(scrape, HttpResponse.BodyHandlers.ofString()).body();
        }

        assertTrue(metrics.contains(capacity), metrics);
    }

    /**
     * url-manager of this JVM on the shared site, storage, broker and ScyllaDB, a cluster of its own; the ports are
     * the same for every node, so the runner reconnects to the next one.
     */
    private static ConfigurableApplicationContext startUrlManager(String queue, String ack) {
        final List<String> args = List.of(
            "--server.port=" + httpPort,
            "--task-grid.node.grpc.port=" + grpcPort,
            "--task-grid.node.cluster.port=0",
            "--url-manager.journal.contact-points=" + scylla.getHost() + ":" + scylla.getMappedPort(CQL_PORT),
            "--url-manager.crawl-delay=" + CRAWL_DELAY.toMillis() + "ms",
            "--url-manager.blob.endpoint=" + s3(""),
            "--url-manager.blob.access-key=any",
            "--url-manager.blob.secret-key=any",
            "--url-manager.rabbit.enabled=true",
            "--url-manager.rabbit.queue=" + queue,
            "--url-manager.rabbit.ack=" + ack,
            "--spring.rabbitmq.host=" + rabbit.getHost(),
            "--spring.rabbitmq.port=" + rabbit.getMappedPort(5672));
        return new SpringApplicationBuilder(UrlManagerApplication.class).run(args.toArray(String[]::new));
    }

    /**
     * The real runner in front of the fetcher of this JVM, connected to the node port of url-manager.
     */
    private static GenericContainer<?> startRunner(String workerId) {
        Testcontainers.exposeHostPorts(grpcPort, fetcherServer.getPort());
        final GenericContainer<?> container = new GenericContainer<>(RUNNER_IMAGE)
            .withNetwork(network)
            .withEnv(Map.of(
                "NODE_ADDRESS", "host.testcontainers.internal:" + grpcPort,
                "HANDLER_TARGET", "host.testcontainers.internal:" + fetcherServer.getPort(),
                "HANDLER_METHOD", "/crawler.fetcher.v1.Fetcher/Fetch",
                "WORKER_ID", workerId,
                "KIND", "fetch",
                "CAPACITY", "4",
                "INLINE_MAX", "0",
                "BLOB_S3_ENDPOINT", "seaweedfs:" + S3_PORT,
                "BLOB_PREFIX", "it/"))
            .waitingFor(Wait.forLogMessage(".*session open.*", 1).withStartupTimeout(WAIT));
        container.start();
        return container;
    }

    private static CompletableFuture<FetchReply> rabbitFetchAsync(String id, String url) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return rabbitFetch(SUBMIT_REQUESTS, id, url);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }, calls);
    }

    /**
     * cql/schema.cql of url-manager, as the init container of the stand applies it; cqlsh waits for the node to serve.
     */
    private static void applySchema(GenericContainer<?> scylla) throws IOException, InterruptedException {
        scylla.copyFileToContainer(MountableFile.forHostPath(Path.of("cql/schema.cql")), "/schema.cql");
        final long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        while (true) {
            final Container.ExecResult result = scylla.execInContainer("cqlsh", "-f", "/schema.cql");
            if (result.getExitCode() == 0) {
                return;
            }
            assertTrue(System.nanoTime() < deadline, "schema not applied: " + result.getStderr());
            Thread.sleep(2_000);
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static FetchReply rabbitFetch(String id, String url) throws Exception {
        return rabbitFetch(REQUESTS, id, url);
    }

    /**
     * Request and reply as a client sends them: the reply comes to the direct reply-to of the template.
     */
    private static FetchReply rabbitFetch(
        String queue,
        String id,
        String url
    ) throws Exception {
        final MessageProperties properties = new MessageProperties();
        properties.setContentType(Replies.CONTENT_TYPE);
        final byte[] body = FetchRequest.newBuilder().setRequestId(id).setUrl(url).build().toByteArray();
        final Message reply = requests.sendAndReceive("", queue, new Message(body, properties));
        assertTrue(reply != null, "no reply within " + WAIT);
        return FetchReply.parseFrom(reply.getBody());
    }

    /**
     * Unacknowledged messages of the request queue, as the broker counts them.
     */
    private static int unacknowledged() throws IOException, InterruptedException {
        return unacknowledged(REQUESTS);
    }

    private static int unacknowledged(String queue) throws IOException, InterruptedException {
        final String out = rabbit.execInContainer("rabbitmqctl", "list_queues", "-q", "name", "messages_unacknowledged").getStdout();
        return out.lines()
            .map(line -> line.trim().split("\\s+"))
            .filter(columns -> columns.length == 2 && columns[0].equals(queue))
            .mapToInt(columns -> Integer.parseInt(columns[1]))
            .findFirst()
            .orElse(0);
    }

    private static HttpResponse<String> fetch(String url) throws IOException, InterruptedException {
        final HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + httpPort + "/fetch"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString("{\"url\": \"" + url + "\"}"))
            .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> fetchUnchecked(String url) {
        try {
            return fetch(url);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /**
     * Requests of the site to paths starting with the prefix, to the host, in the order of arrival.
     */
    private static List<ServeEvent> served(String pathPrefix, String host) {
        return site.getAllServeEvents().stream()
            .filter(e -> e.getRequest().getUrl().startsWith(pathPrefix))
            .filter(e -> e.getRequest().getHeader("Host").startsWith(host + ":"))
            .sorted(Comparator.comparing(e -> e.getRequest().getLoggedDate()))
            .toList();
    }

    private static long started(ServeEvent event) {
        return event.getRequest().getLoggedDate().getTime();
    }

    private static void gatewaySubmit(
        TaskGatewayGrpc.TaskGatewayBlockingStub gateway,
        String client,
        String id,
        String url
    ) {
        gateway.submit(SubmitRequest.newBuilder()
            .setClient(client).setConsumer("0").setId(id)
            .setPayload(FetchRequest.newBuilder().setUrl(url).build().toByteString())
            .build());
    }

    private static <T> StreamObserver<T> collect(BlockingQueue<T> into) {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                into.add(value);
            }

            @Override
            public void onError(Throwable error) {
            }

            @Override
            public void onCompleted() {
            }
        };
    }

    private static <T> StreamObserver<T> collect(CompletableFuture<T> into) {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                into.complete(value);
            }

            @Override
            public void onError(Throwable error) {
                into.completeExceptionally(error);
            }

            @Override
            public void onCompleted() {
            }
        };
    }

    private static String sitemap(int size) {
        final StringBuilder out = new StringBuilder(size + 64);
        for (int i = 0; out.length() < size; i++) {
            out.append("<url><loc>https://example.com/page/").append(i).append("</loc></url>\n");
        }
        out.setLength(size);
        return out.toString();
    }

    /**
     * The bucket of the runner, repeated until the storage takes a write: the port is open before the S3 gateway
     * answers, and its volumes start later still.
     */
    private static void createBucket() throws InterruptedException {
        final HttpRequest bucket = HttpRequest.newBuilder(s3("/" + BUCKET)).PUT(HttpRequest.BodyPublishers.noBody()).build();
        final HttpRequest probe = HttpRequest.newBuilder(s3("/" + BUCKET + "/probe"))
            .PUT(HttpRequest.BodyPublishers.ofString("probe"))
            .build();
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (send(bucket) >= 500 || send(probe) != 200) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("SeaweedFS takes no writes: " + storage.getLogs());
            }
            Thread.sleep(200);
        }
    }

    /**
     * Status of the answer; no answer at all - 503.
     */
    private static int send(HttpRequest request) throws InterruptedException {
        try {
            return HTTP.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        } catch (IOException e) {
            return 503;
        }
    }

    private static URI s3(String path) {
        return URI.create("http://" + storage.getHost() + ":" + storage.getMappedPort(S3_PORT) + path);
    }
}
