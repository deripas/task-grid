package io.github.deripas.taskgrid.boot.node.grpc;

import io.github.deripas.taskgrid.boot.node.config.NodeProperties;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.remote.domain.RunnerHello;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.grpc.NodeService;
import io.github.deripas.taskgrid.worker.remote.port.Runners;
import io.github.deripas.taskgrid.worker.remote.port.Session;
import io.github.deripas.taskgrid.worker.remote.port.SessionChannel;
import io.github.deripas.taskgrid.worker.remote.v1.Hello;
import io.github.deripas.taskgrid.worker.remote.v1.NodeGrpc;
import io.github.deripas.taskgrid.worker.remote.v1.NodeMessage;
import io.github.deripas.taskgrid.worker.remote.v1.RunnerMessage;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Keepalive of the node: a runner whose connection hangs (open, nothing passes) loses its session; a quiet but live
 * one keeps it. The runners here do not ping: only the pings of the server are checked. gRPC raises the keepalive
 * time to 10s, so the test takes ~11s. Age of the connections: an old one is closed, its calls end after the grace.
 */
class NodeServerTest {
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final NodeProperties.Keepalive KEEPALIVE = new NodeProperties.Keepalive(Duration.ofSeconds(10), Duration.ofMillis(500),
        Duration.ofSeconds(5));

    /**
     * Kinds of the sessions open on the node.
     */
    private final Set<String> open = ConcurrentHashMap.newKeySet();
    private final Runners runners = new Runners() {
        @Override
        public Session connect(RunnerHello hello, SessionChannel channel) {
            open.add(hello.kind().value());
            return new Session() {
                @Override
                public void credit(long limit) {
                }

                @Override
                public void drain() {
                }

                @Override
                public void closed(String reason) {
                    open.remove(hello.kind().value());
                }
            };
        }

        @Override
        public CompletionStage<Void> complete(WorkerId workerId, AttemptResult result) {
            return CompletableFuture.completedFuture(null);
        }
        @Override
        public void notStarted(
            WorkerId workerId,
            TaskId taskId,
            int attempt,
            Map<String, String> meta
        ) {
        }
    };
    private final List<AutoCloseable> resources = new ArrayList<>();
    private NodeServer server;

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable resource : resources.reversed()) {
            resource.close();
        }
        if (server != null) {
            server.stop();
        }
    }

    @Test
    void hungRunnerLosesItsSession() throws Exception {
        start(new NodeProperties.ConnectionAge(Duration.ofHours(1), Duration.ofSeconds(30)));
        final FreezingProxy hung = new FreezingProxy(server.port());
        final FreezingProxy live = new FreezingProxy(server.port());
        connect(hung, "hung");
        connect(live, "live");
        await("both sessions open", () -> open.contains("hung") && open.contains("live"));

        hung.freeze();

        await("hung session closed", () -> !open.contains("hung"));
        // the live one answered the same pings
        Thread.sleep(500);
        assertTrue(open.contains("live"));
    }

    @Test
    void oldConnectionEndsItsSessionAfterTheGrace() throws Exception {
        start(new NodeProperties.ConnectionAge(Duration.ofSeconds(1), Duration.ofSeconds(1)));
        final FreezingProxy proxy = new FreezingProxy(server.port());
        connect(proxy, "old");
        await("session open", () -> open.contains("old"));

        await("session closed with its connection", () -> !open.contains("old"));
    }

    private void start(NodeProperties.ConnectionAge age) {
        server = new NodeServer(new NodeProperties.Grpc(0, KEEPALIVE, age, Duration.ofSeconds(1)),
            List.of(new NodeService(runners, "node-1")));
        server.start();
    }

    private void connect(FreezingProxy proxy, String kind) {
        final ManagedChannel channel = Grpc.newChannelBuilderForAddress("localhost", proxy.port(), InsecureChannelCredentials.create())
            .build();
        resources.add(() -> channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        final StreamObserver<RunnerMessage> session = NodeGrpc.newStub(channel).connect(new StreamObserver<>() {
            @Override
            public void onNext(NodeMessage message) {
            }

            @Override
            public void onError(Throwable error) {
            }

            @Override
            public void onCompleted() {
            }
        });
        session.onNext(RunnerMessage.newBuilder()
            .setHello(Hello.newBuilder().setWorkerId("worker-" + kind).setInstanceId("i").setKind(kind).setCapacity(1))
            .build());
    }

    private static void await(String what, Check check) throws InterruptedException {
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (!check.ok()) {
            assertTrue(System.nanoTime() < deadline, "not within " + WAIT + ": " + what);
            Thread.sleep(20);
        }
    }

    private interface Check {
        boolean ok();
    }

    /**
     * TCP proxy to the node; frozen - keeps its connections open and passes nothing, like a hung network path.
     */
    private final class FreezingProxy {
        private final ServerSocket listener;
        private final CountDownLatch frozen = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        FreezingProxy(int target) throws IOException {
            this.listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            resources.add(() -> {
                released.countDown();
                listener.close();
            });
            Thread.ofVirtual().start(() -> accept(target));
        }

        int port() {
            return listener.getLocalPort();
        }

        void freeze() {
            frozen.countDown();
        }

        private void accept(int target) {
            try {
                while (true) {
                    final Socket in = listener.accept();
                    final Socket out = new Socket(InetAddress.getLoopbackAddress(), target);
                    resources.add(in);
                    resources.add(out);
                    Thread.ofVirtual().start(() -> pipe(in, out));
                    Thread.ofVirtual().start(() -> pipe(out, in));
                }
            } catch (IOException e) {
                // closed
            }
        }

        private void pipe(Socket from, Socket to) {
            final byte[] buffer = new byte[32 * 1024];
            try {
                final InputStream input = from.getInputStream();
                final OutputStream output = to.getOutputStream();
                int n;
                while ((n = input.read(buffer)) >= 0) {
                    if (frozen.getCount() == 0) {
                        released.await();
                        return;
                    }
                    output.write(buffer, 0, n);
                }
            } catch (IOException e) {
                // closed
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
