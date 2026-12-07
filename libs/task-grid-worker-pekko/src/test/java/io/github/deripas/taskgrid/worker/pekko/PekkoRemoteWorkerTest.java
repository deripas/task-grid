package io.github.deripas.taskgrid.worker.pekko;

import io.github.deripas.taskgrid.dispatch.Dispatcher;
import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.queue.memory.MemoryTaskQueue;
import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.task.TaskResult;
import io.github.deripas.taskgrid.task.TaskStatus;
import io.github.deripas.taskgrid.worker.Assignment;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.Worker;
import io.github.deripas.taskgrid.worker.remote.domain.Load;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.grpc.NodeService;
import io.github.deripas.taskgrid.worker.remote.settings.Fence;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import io.github.deripas.taskgrid.worker.remote.v1.RunnerMessage;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.ddata.Key;
import org.apache.pekko.cluster.ddata.LWWMap;
import org.apache.pekko.cluster.ddata.LWWMapKey;
import org.apache.pekko.cluster.ddata.SelfUniqueAddress;
import org.apache.pekko.cluster.ddata.typed.javadsl.DistributedData;
import org.apache.pekko.cluster.ddata.typed.javadsl.Replicator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Nodes of a cluster with the remote worker over in-process gRPC and test runners in place of runner:
 * queue -> pool of the kind (on the node of the queue) -> pool of the node of the runner -> Node.Connect -> runner
 * -> Node.Complete -> queue -> results. The queue lives on the first node; results that come to another node go to it
 * as well.
 */
class PekkoRemoteWorkerTest {
    private static final Duration WAIT = Duration.ofSeconds(10);
    /**
     * An attempt may run 800 ms after it is written to a stream.
     */
    private static final Fence FENCE = new Fence(Duration.ofMillis(300), Duration.ofMillis(100), Duration.ofMillis(300), Map.of(),
        Duration.ofMillis(100));

    private final Map<String, CompletableFuture<TaskResult>> results = new ConcurrentHashMap<>();
    private final List<TestRunner> runners = new ArrayList<>();
    private final List<Node> nodes = new ArrayList<>();
    private MemoryTaskQueue queue;

    @AfterEach
    void stop() throws InterruptedException {
        runners.forEach(TestRunner::close);
        for (Node node : nodes.reversed()) {
            node.close();
        }
        if (queue != null) {
            queue.close();
        }
    }

    @Test
    void tasksOfAKeyRunOnTheirPreferredRunner() throws IOException {
        final Node node = first(settings(Duration.ofSeconds(10), Duration.ofSeconds(30)));
        final TestRunner a = runner(node, "worker-a", 4, attempt -> attempt.getPayload().toByteArray());
        final TestRunner b = runner(node, "worker-b", 4, attempt -> attempt.getPayload().toByteArray());

        submitKeyed(100, 10);

        assertKeysOnOneWorker(10, a, b);
    }

    /**
     * Runners on two nodes: the affinity key holds over all of them, an attempt goes to the node of its runner. Until
     * the directory comes, a node knows only its own sessions - the test waits for it.
     */
    @Test
    void keysHoldOverTheRunnersOfAllNodes() throws IOException, InterruptedException {
        final RemoteSettings settings = settings(Duration.ofSeconds(10), Duration.ofSeconds(30));
        final Node first = first(settings);
        final Node second = next(first, settings);
        final TestRunner a = runner(first, "worker-a", 4, attempt -> attempt.getPayload().toByteArray());
        final TestRunner b = runner(second, "worker-b", 4, attempt -> attempt.getPayload().toByteArray());
        awaitDirectory(first, 2);

        submitKeyed(100, 10);

        assertKeysOnOneWorker(10, a, b);
    }

    /**
     * The only runner is on another node: the node of the queue works through it (its attempts wait until the
     * directory comes).
     */
    @Test
    void aNodeWithoutRunnersSendsItsAttemptsToTheNodeOfARunner() throws IOException, InterruptedException {
        final RemoteSettings settings = settings(Duration.ofMillis(200), Duration.ofSeconds(30));
        final Node first = first(settings);
        final Node second = next(first, settings);
        final TestRunner s = runner(second, "worker-b", 2, attempt -> attempt.getPayload().toByteArray());

        for (int i = 0; i < 20; i++) {
            submit("task-" + i, Map.of(Worker.KIND, "echo"));
        }
        for (int i = 0; i < 20; i++) {
            final TaskResult result = await("task-" + i);
            assertEquals(TaskStatus.DONE, result.status(), result.error());
            assertEquals("1", result.meta().get(TaskQueue.ATTEMPTS));
        }
        assertEquals(20, s.received().size());
        assertEquals(0, first.worker.load().getOrDefault(new Kind("echo"), Load.EMPTY).capacity());
    }

    /**
     * The session of a runner breaks (to the node a crash and a broken link look the same: the process may still run
     * the attempt, its result may come through another node) and it does not come back: the attempt is unknown - when
     * its window is over the queue gets a RETRY and hands out the next attempt to another runner.
     */
    @Test
    void attemptOfALostRunnerIsRetriedByTheQueueAfterItsWindow() throws IOException, InterruptedException {
        final Node node = first(settings(Duration.ofMillis(200), Duration.ofSeconds(30)));
        final CountDownLatch started = new CountDownLatch(1);
        final TestRunner stuck = runner(node, "worker-a", 1, attempt -> {
            started.countDown();
            new CountDownLatch(1).await();
            throw new IllegalStateException("unreachable");
        });
        // before the attempt is written to the stream
        final long sentBefore = System.nanoTime();
        submit("task-1", Map.of(Worker.KIND, "echo"));
        assertTrue(started.await(WAIT.toSeconds(), TimeUnit.SECONDS));

        final CompletableFuture<Long> takenOver = new CompletableFuture<>();
        runner(node, "worker-b", 1, attempt -> {
            takenOver.complete(System.nanoTime());
            return "done".getBytes(StandardCharsets.UTF_8);
        });
        stuck.crash();

        final TaskResult result = await("task-1");
        assertEquals(TaskStatus.DONE, result.status(), result.error());
        assertEquals("2", result.meta().get(TaskQueue.ATTEMPTS));
        final Duration after = Duration.ofNanos(takenOver.join() - sentBefore);
        assertTrue(after.compareTo(FENCE.window(new Kind("echo"))) >= 0, "given out again after " + after);
    }

    /**
     * The runner did not call the handler: the attempt goes to a runner again, not counted.
     */
    @Test
    void notStartedAttemptIsGivenOutAgain() throws IOException {
        final Node node = first(RemoteSettings.DEFAULTS);
        final AtomicInteger calls = new AtomicInteger();
        final TestRunner s = runner(node, "worker-a", 1, attempt -> {
            if (calls.incrementAndGet() == 1) {
                throw new TestRunner.NotStarted();
            }
            return "done".getBytes(StandardCharsets.UTF_8);
        });
        submit("task-1", Map.of(Worker.KIND, "echo"));

        final TaskResult result = await("task-1");
        assertEquals(TaskStatus.DONE, result.status(), result.error());
        assertEquals("1", result.meta().get(TaskQueue.ATTEMPTS));
        assertEquals(List.of(1, 1), s.received().stream().map(io.github.deripas.taskgrid.worker.remote.v1.Attempt::getNumber).toList());
        assertEquals(30_000, s.received().getFirst().getRunWithinMs(), "the bounds go with the attempt");
    }

    /**
     * A result comes to a node without a pool of its kind (the runner repeats it through a random node): it goes to the
     * pool that holds the runner by the directory, which frees the attempt at once, not after two windows.
     */
    @Test
    void aResultThroughANodeWithoutAPoolFreesTheAttemptInThePoolOfTheRunner() throws IOException, InterruptedException {
        final RemoteSettings settings = settings(Duration.ofMillis(200), Duration.ofSeconds(30));
        final Node first = first(settings);
        final Node second = next(first, settings);
        final CountDownLatch started = new CountDownLatch(1);
        // bounded: a failed assertion must not leave the handler hanging on the stop of the test
        final CountDownLatch release = new CountDownLatch(1);
        final TestRunner stuck = runner(first, "worker-a", 1, attempt -> {
            started.countDown();
            release.await(WAIT.toSeconds(), TimeUnit.SECONDS);
            return new byte[0];
        });
        try {
            awaitDirectory(second, 1);
            submit("task-1", Map.of(Worker.KIND, "echo"));
            assertTrue(started.await(WAIT.toSeconds(), TimeUnit.SECONDS));
            awaitLoad(first, new Load(0, 1, 1));
            assertFalse(second.worker.load().containsKey(new Kind("echo")), "no pool of the kind on the second node");

            final Task task = new Task(new TaskId("task-1"), Blob.of(new byte[] {1}), Map.of(Worker.KIND, "echo"));
            final long reported = System.nanoTime();
            second.worker.complete(new WorkerId("worker-a"), AttemptResult.retry(new Attempt(task, 1), "through another node"));
            awaitLoad(first, new Load(0, 0, 1));
            final Duration freedAfter = Duration.ofNanos(System.nanoTime() - reported);
            assertTrue(freedAfter.compareTo(FENCE.window(new Kind("echo"))) < 0, "freed after " + freedAfter);
        } finally {
            release.countDown();
            stuck.crash();
        }
    }

    /**
     * The pool of another node does not answer the offer: the attempt may still run there, so the worker reports
     * nothing - the queue retries it after its attempt timeout.
     */
    @Test
    void anOfferNotAnsweredIsNotRetriedByTheWorker() throws Exception {
        final Node node = first(settings(Duration.ofMillis(200), Duration.ofMillis(300)));
        final List<AttemptResult> reported = new CopyOnWriteArrayList<>();
        node.worker.onComplete(result -> {
            reported.add(result);
            return CompletableFuture.completedFuture(null);
        });
        // a node in the directory whose pool never answers
        final TestProbe<NodePool.Command> silent = node.testKit.createTestProbe();
        final TestProbe<Replicator.UpdateResponse<LWWMap<String, NodePool.Entry>>> updated = node.testKit.createTestProbe();
        final SelfUniqueAddress self = DistributedData.get(node.testKit.system()).selfUniqueAddress();
        final NodePool.Entry entry = new NodePool.Entry(silent.ref(), List.of(new NodePool.Runner(new WorkerId("worker-x"), 1)), 1);
        DistributedData.get(node.testKit.system()).replicator().tell(new Replicator.Update<>(
            LWWMapKey.<String, NodePool.Entry>create("task-grid-worker-directory-echo"), LWWMap.create(), Replicator.writeLocal(),
            updated.ref(), map -> map.put(self, "silent-node", entry)));
        updated.receiveMessage();

        final Task task = new Task(new TaskId("task-1"), Blob.of(new byte[] {1}), Map.of(Worker.KIND, "echo"));
        final CompletableFuture<Assignment> assignment = node.worker.assign(new Attempt(task, 1)).toCompletableFuture();
        assertEquals(task.id(), ((NodePool.Offer) silent.receiveMessage(WAIT)).attempt().task().id());
        assertEquals(new Assignment.Accepted(), assignment.get(WAIT.toSeconds(), TimeUnit.SECONDS));
        Thread.sleep(FENCE.window(new Kind("echo")).toMillis());
        assertTrue(reported.isEmpty(), "reported: " + reported);
    }

    @Test
    void drainingRunnerFinishesItsAttemptAndGetsNoMore() throws IOException, InterruptedException {
        final Node node = first(RemoteSettings.DEFAULTS);
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final TestRunner draining = runner(node, "worker-a", 2, attempt -> {
            started.countDown();
            release.await();
            return "first".getBytes(StandardCharsets.UTF_8);
        });
        submit("task-1", Map.of(Worker.KIND, "echo"));
        assertTrue(started.await(WAIT.toSeconds(), TimeUnit.SECONDS));

        draining.drain();
        final TestRunner next = runner(node, "worker-b", 1, attempt -> "second".getBytes(StandardCharsets.UTF_8));
        submit("task-2", Map.of(Worker.KIND, "echo"));
        assertEquals(TaskStatus.DONE, await("task-2").status());
        assertFalse(draining.ended().isDone(), "the session waits for its attempt in progress");

        release.countDown();
        final TaskResult first = await("task-1");
        assertEquals(TaskStatus.DONE, first.status(), first.error());
        assertEquals("1", first.meta().get(TaskQueue.ATTEMPTS));
        assertEquals(Status.Code.OK, draining.ended().orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join().getCode());
        assertEquals(1, draining.received().size());
        assertEquals(1, next.received().size());
    }

    @Test
    void taskOfAKindWithoutRunnersFails() throws IOException {
        final Node node = first(settings(Duration.ofMillis(200), Duration.ofMillis(200)));
        runner(node, "worker-a", 1, attempt -> new byte[0]);

        submit("task-1", Map.of(Worker.KIND, "render", "client.request-id", "r-1"));

        final TaskResult result = await("task-1");
        assertEquals(TaskStatus.FAILED, result.status());
        assertTrue(result.error().contains("no credit from runners of kind render"), result.error());
        assertEquals("r-1", result.meta().get("client.request-id"));
    }

    @Test
    void loadOfThePoolComesToTheNode() throws IOException, InterruptedException {
        final Node node = first(RemoteSettings.DEFAULTS);
        runner(node, "worker-a", 3, attempt -> new byte[0]);
        runner(node, "worker-b", 2, attempt -> new byte[0]);

        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (!new Load(0, 0, 5).equals(node.worker.load().get(new Kind("echo")))) {
            assertTrue(System.nanoTime() < deadline, "load: " + node.worker.load());
            Thread.sleep(50);
        }
    }

    /**
     * No node with sessions: the attempt is parked. One per task - a newer attempt supersedes the parked one (accepted,
     * dropped), the same one again is accepted and dropped.
     */
    @Test
    void oneParkedAttemptPerTask() throws IOException, InterruptedException {
        final Node node = first(settings(Duration.ofMillis(200), Duration.ofSeconds(30)));
        final Task task = new Task(new TaskId("task-1"), Blob.of(new byte[] {1}), Map.of(Worker.KIND, "echo"));

        final CompletableFuture<Assignment> first = node.worker.assign(new Attempt(task, 1)).toCompletableFuture();
        final CompletableFuture<Assignment> second = node.worker.assign(new Attempt(task, 2)).toCompletableFuture();
        assertEquals(new Assignment.Accepted(), first.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join(), "superseded");
        final CompletableFuture<Assignment> again = node.worker.assign(new Attempt(task, 2)).toCompletableFuture();
        assertEquals(new Assignment.Accepted(), again.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join(), "dropped");
        assertFalse(second.isDone(), "parked until a runner comes");

        final TestRunner s = runner(node, "worker-a", 1, attempt -> new byte[0]);
        assertEquals(new Assignment.Accepted(), second.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join());
        // accepted once written to the stream; the runner gets it a moment later
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (s.received().isEmpty()) {
            assertTrue(System.nanoTime() < deadline, "the parked attempt never came to the runner");
            Thread.sleep(10);
        }
        assertEquals(List.of(2), s.received().stream().map(io.github.deripas.taskgrid.worker.remote.v1.Attempt::getNumber).toList());
    }

    /**
     * A pool with nothing to do stops after idle-timeout and its load is gone; the next session of the kind starts a new
     * one.
     */
    @Test
    void anIdlePoolStopsAndTheNextSessionStartsANewOne() throws IOException, InterruptedException {
        final Node node = first(RemoteSettings.DEFAULTS);
        final TestRunner a = runner(node, "worker-a", 2, attempt -> new byte[0]);
        awaitLoad(node, new Load(0, 0, 2));
        a.drain();
        awaitLoad(node, null);

        runner(node, "worker-b", 1, attempt -> "done".getBytes(StandardCharsets.UTF_8));
        submit("task-1", Map.of(Worker.KIND, "echo"));
        assertEquals(TaskStatus.DONE, await("task-1").status());
        awaitLoad(node, new Load(0, 0, 1));
    }

    /**
     * The meta of a result may name any kind: no pool is started for it on a node without one.
     */
    @Test
    void aResultOfAnUnknownKindStartsNoPool() throws IOException, InterruptedException {
        final Node node = first(RemoteSettings.DEFAULTS);
        final Task task = new Task(new TaskId("task-1"), Blob.of(new byte[] {1}), Map.of(Worker.KIND, "ghost"));
        node.worker.complete(new WorkerId("worker-x"), AttemptResult.retry(new Attempt(task, 1), "test"));
        node.worker.notStarted(new WorkerId("worker-x"), task.id(), 1, task.meta());

        Thread.sleep(500);
        assertFalse(node.worker.load().containsKey(new Kind("ghost")), "load: " + node.worker.load());
    }

    @Test
    void repeatedHelloIsAProtocolViolation() throws IOException {
        final Node node = first(RemoteSettings.DEFAULTS);
        final TestRunner s = runner(node, "worker-a", 1, attempt -> new byte[0]);
        s.send(RunnerMessage.newBuilder().setHello(RunnerMessage.getDefaultInstance().getHello()).build());

        final Status status = s.ended().orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();
        assertEquals(Status.Code.INVALID_ARGUMENT, status.getCode());
        assertEquals("repeated hello", status.getDescription());
    }

    /**
     * Until the load of the kind on the node is that; {@code null} - none (no pool of the kind).
     */
    private static void awaitLoad(Node node, Load load) throws InterruptedException {
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (!Objects.equals(load, node.worker.load().get(new Kind("echo")))) {
            assertTrue(System.nanoTime() < deadline, "load: " + node.worker.load() + ", want " + load);
            Thread.sleep(50);
        }
    }

    private static RemoteSettings settings(Duration affinityWait, Duration assignTimeout) {
        return new RemoteSettings(Duration.ofMillis(10), affinityWait, Duration.ofMillis(20), assignTimeout, Duration.ofMillis(300),
            FENCE);
    }

    /**
     * The first node, with the queue.
     */
    private Node first(RemoteSettings settings) throws IOException {
        queue = new MemoryTaskQueue(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        queue.onResult((result, requests) -> {
            requests.forEach(request -> result(request.id().id().value()).complete(result));
            return CompletableFuture.completedFuture(null);
        });
        final Node node = new Node(TestCluster.start("worker"), settings);
        Dispatcher.connect(queue, node.worker);
        return node;
    }

    /**
     * Another node: its results go to the queue of the first one.
     */
    private Node next(Node seed, RemoteSettings settings) throws IOException, InterruptedException {
        final Node node = new Node(TestCluster.join(seed.testKit), settings);
        node.worker.onComplete(queue::complete);
        return node;
    }

    private TestRunner runner(
        Node node,
        String workerId,
        int capacity,
        TestRunner.Handler handler
    ) {
        final TestRunner s = new TestRunner(node.channel, workerId, "echo", capacity, handler);
        runners.add(s);
        return s;
    }

    /**
     * {@code count} tasks over {@code keys} affinity keys; all of them done with their own payload.
     */
    private void submitKeyed(int count, int keys) {
        final List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            final String id = "task-" + i;
            ids.add(id);
            submit(id, Map.of(Worker.KIND, "echo", Worker.AFFINITY_KEY, "key-" + (i % keys)));
        }
        for (String id : ids) {
            final TaskResult result = await(id);
            assertEquals(TaskStatus.DONE, result.status(), result.error());
            assertEquals(Blob.of(id.getBytes(StandardCharsets.UTF_8)), result.body());
        }
    }

    /**
     * Until the directory of the kind on the node lists that many sessions, and its pools have seen it.
     */
    private static void awaitDirectory(Node node, int sessions) throws InterruptedException {
        final TestProbe<Replicator.GetResponse<LWWMap<String, NodePool.Entry>>> probe = node.testKit.createTestProbe();
        final Key<LWWMap<String, NodePool.Entry>> key = LWWMapKey.create("task-grid-worker-directory-echo");
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (true) {
            DistributedData.get(node.testKit.system()).replicator().tell(new Replicator.Get<>(key, Replicator.readLocal(), probe.ref()));
            if (probe.receiveMessage() instanceof Replicator.GetSuccess<LWWMap<String, NodePool.Entry>> success
                && success.get(key).getEntries().values().stream().mapToInt(e -> e.sessions().size()).sum() >= sessions) {
                // the pools subscribed to the directory are told within a few notify intervals
                Thread.sleep(500);
                return;
            }
            assertTrue(System.nanoTime() < deadline, "directory without " + sessions + " sessions");
            Thread.sleep(50);
        }
    }

    private static void assertKeysOnOneWorker(int keys, TestRunner... runners) {
        final Map<String, Set<String>> workersByKey = new HashMap<>();
        for (TestRunner s : runners) {
            s.received().forEach(attempt -> workersByKey
                .computeIfAbsent(attempt.getMetaOrThrow(Worker.AFFINITY_KEY), k -> new HashSet<>())
                .add(s.workerId()));
        }
        assertEquals(keys, workersByKey.size());
        workersByKey.forEach((key, workers) -> assertEquals(1, workers.size(), key + " ran on " + workers));
        for (TestRunner s : runners) {
            assertFalse(s.received().isEmpty(), "keys are spread over all runners: " + s.workerId());
        }
    }

    private void submit(String id, Map<String, String> meta) {
        // the task id is given: tasks with the same payload stay apart
        final Task task = new Task(new TaskId(id), Blob.of(id.getBytes(StandardCharsets.UTF_8)), meta);
        final RequestId request = new RequestId(new ClientId("test"), new ConsumerId("0"), new ClientTaskId(id));
        queue.submit(task, Request.of(request)).toCompletableFuture().join();
    }

    private TaskResult await(String id) {
        return result(id).orTimeout(WAIT.toMillis(), TimeUnit.MILLISECONDS).join();
    }

    private CompletableFuture<TaskResult> result(String requestId) {
        return results.computeIfAbsent(requestId, id -> new CompletableFuture<>());
    }

    /**
     * A node: its actor system, its worker, its gRPC server for runners.
     */
    private final class Node {
        final ActorTestKit testKit;
        final PekkoRemoteWorker worker;
        final Server server;
        final ManagedChannel channel;

        Node(ActorTestKit testKit, RemoteSettings settings) throws IOException {
            this.testKit = testKit;
            this.worker = PekkoRemoteWorker.start(testKit.system(), settings);
            final String name = InProcessServerBuilder.generateName();
            this.server = InProcessServerBuilder.forName(name).addService(new NodeService(worker, "node-" + nodes.size())).build().start();
            this.channel = InProcessChannelBuilder.forName(name).build();
            nodes.add(this);
        }

        void close() throws InterruptedException {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            testKit.shutdownTestKit();
        }
    }
}
