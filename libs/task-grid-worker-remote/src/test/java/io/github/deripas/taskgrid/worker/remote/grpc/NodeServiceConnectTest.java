package io.github.deripas.taskgrid.worker.remote.grpc;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.remote.domain.AttemptBounds;
import io.github.deripas.taskgrid.worker.remote.domain.RunnerHello;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.port.Runners;
import io.github.deripas.taskgrid.worker.remote.port.Session;
import io.github.deripas.taskgrid.worker.remote.port.SessionChannel;
import io.github.deripas.taskgrid.worker.remote.v1.Hello;
import io.github.deripas.taskgrid.worker.remote.v1.NodeGrpc;
import io.github.deripas.taskgrid.worker.remote.v1.NodeMessage;
import io.github.deripas.taskgrid.worker.remote.v1.RunnerMessage;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Connect: a runner that avoids this node gets Move with its id and the end of the stream, without a session; the
 * session of the engine moves the runner the same way; an attempt goes with its bounds, one without an inline payload is
 * not written; a capacity above the limit is refused.
 */
class NodeServiceConnectTest {
    private static final long WAIT_SECONDS = 5;

    private final List<RunnerHello> connected = new CopyOnWriteArrayList<>();
    private final CompletableFuture<SessionChannel> channel = new CompletableFuture<>();
    private Server server;
    private ManagedChannel client;

    @BeforeEach
    void start() throws IOException {
        final Runners runners = new Runners() {
            @Override
            public Session connect(RunnerHello hello, SessionChannel sessionChannel) {
                connected.add(hello);
                channel.complete(sessionChannel);
                return new Session() {
                    @Override
                    public void credit(long limit) {
                    }

                    @Override
                    public void drain() {
                    }

                    @Override
                    public void closed(String reason) {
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
        final String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).addService(new NodeService(runners, "node-a")).build().start();
        client = InProcessChannelBuilder.forName(name).build();
    }

    @AfterEach
    void stop() throws InterruptedException {
        client.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void runnerAvoidingThisNodeIsSentAway() throws Exception {
        final Stream stream = connect("node-a");

        assertEquals("node-a", stream.messages.get(WAIT_SECONDS, TimeUnit.SECONDS).getMove().getNode());
        stream.ended.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertTrue(connected.isEmpty(), "no session: " + connected);
    }

    @Test
    void runnerAvoidingAnotherNodeGetsASessionAndMoveSendsItAway() throws Exception {
        final Stream stream = connect("node-b");
        channel.get(WAIT_SECONDS, TimeUnit.SECONDS).move();

        assertEquals("node-a", stream.messages.get(WAIT_SECONDS, TimeUnit.SECONDS).getMove().getNode());
        stream.ended.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(1, connected.size());
    }

    @Test
    void attemptGoesWithItsBounds() throws Exception {
        final Stream stream = connect("");
        final Task task = new Task(new TaskId("t1"), Blob.of(new byte[] {1}), Map.of("kind", "echo"));

        assertTrue(channel.get(WAIT_SECONDS, TimeUnit.SECONDS).attempt(new Attempt(task, 2), new AttemptBounds(2_000, 5_000)));
        final io.github.deripas.taskgrid.worker.remote.v1.Attempt sent = stream.messages.get(WAIT_SECONDS, TimeUnit.SECONDS)
            .getAttempt();
        assertEquals("t1", sent.getTaskId());
        assertEquals(2, sent.getNumber());
        assertEquals(2_000, sent.getStartWithinMs());
        assertEquals(5_000, sent.getRunWithinMs());
    }

    /**
     * The capacity of a runner is bounded: the sums of a pool stay far from overflow.
     */
    @Test
    void capacityAboveTheLimitIsAProtocolViolation() throws Exception {
        final Stream stream = connect("", RunnerHello.MAX_CAPACITY + 1);

        final ExecutionException e = assertThrows(ExecutionException.class, () -> stream.ended.get(WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(e.getCause()).getCode());
        assertTrue(connected.isEmpty(), "no session: " + connected);
    }

    @Test
    void attemptWithoutAnInlinePayloadIsNotWritten() throws Exception {
        connect("");
        final Task task = new Task(new TaskId("t1"), new Blob.Ref("s3://b/k", 1, "sha", null), Map.of("kind", "echo"));

        assertThrows(IllegalArgumentException.class,
            () -> channel.get(WAIT_SECONDS, TimeUnit.SECONDS).attempt(new Attempt(task, 1), new AttemptBounds(1, 1)));
    }

    private Stream connect(String avoid) {
        return connect(avoid, 1);
    }

    private Stream connect(String avoid, int capacity) {
        final Stream stream = new Stream();
        final StreamObserver<RunnerMessage> requests = NodeGrpc.newStub(client).connect(stream);
        requests.onNext(RunnerMessage.newBuilder()
            .setHello(Hello.newBuilder().setWorkerId("w1").setInstanceId("i1").setKind("echo").setCapacity(capacity).setAvoidNode(avoid))
            .build());
        return stream;
    }

    /**
     * The first message of the node and the end of the stream.
     */
    private static final class Stream implements StreamObserver<NodeMessage> {
        final CompletableFuture<NodeMessage> messages = new CompletableFuture<>();
        final CompletableFuture<Void> ended = new CompletableFuture<>();

        @Override
        public void onNext(NodeMessage message) {
            messages.complete(message);
        }

        @Override
        public void onError(Throwable error) {
            ended.completeExceptionally(error);
        }

        @Override
        public void onCompleted() {
            ended.complete(null);
        }
    }
}
