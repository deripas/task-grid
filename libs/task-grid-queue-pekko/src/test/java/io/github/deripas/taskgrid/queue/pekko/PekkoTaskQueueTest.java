package io.github.deripas.taskgrid.queue.pekko;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.github.deripas.taskgrid.dispatch.Dispatcher;
import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.queue.memory.MemoryTaskStore;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent;
import io.github.deripas.taskgrid.queue.partition.PartitionSnapshot;
import io.github.deripas.taskgrid.queue.store.Slot;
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
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.Worker;
import io.github.deripas.taskgrid.worker.local.LocalWorker;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.actor.typed.javadsl.Adapter;
import org.apache.pekko.cluster.sharding.ShardRegion;
import org.apache.pekko.cluster.sharding.typed.GetShardRegionState;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.Join;
import org.apache.pekko.japi.Pair;
import org.apache.pekko.persistence.testkit.PersistenceTestKitPlugin;
import org.apache.pekko.persistence.testkit.PersistenceTestKitSnapshotPlugin;
import org.apache.pekko.persistence.testkit.SnapshotMeta;
import org.apache.pekko.persistence.testkit.javadsl.PersistenceTestKit;
import org.apache.pekko.persistence.testkit.javadsl.SnapshotTestKit;
import org.apache.pekko.persistence.typed.PersistenceId;
import org.apache.pekko.serialization.jackson.JacksonObjectMapperProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The queue on a one-node cluster with the journal, snapshots and the task store in memory. Every message, event and
 * snapshot goes through its serializer, as between nodes and into a real journal.
 */
class PekkoTaskQueueTest {
    private static final Duration PAUSE = Duration.ofMillis(300);
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration IDLE = Duration.ofSeconds(1);

    private final Map<String, CompletableFuture<TaskResult>> results = new ConcurrentHashMap<>();
    private final BlockingQueue<Attempt> ready = new LinkedBlockingQueue<>();
    private final MemoryTaskStore store = new MemoryTaskStore();
    private ActorTestKit testKit;
    private PekkoTaskQueue queue;

    @AfterEach
    void stop() {
        testKit.shutdownTestKit();
    }

    @Test
    void tasksOfAKeyRunOneAtATimeWithThePauseBetween() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.fixed(PAUSE));
        submit(task("a1", "a.com"));
        submit(task("a2", "a.com"));
        submit(task("b1", "b.com"));

        final Map<String, Attempt> started = new HashMap<>();
        for (int i = 0; i < 2; i++) {
            final Attempt attempt = take();
            started.put(attempt.task().id().value(), attempt);
        }
        assertEquals(Set.of("a1", "b1"), started.keySet());
        assertTrue(ready.poll(200, TimeUnit.MILLISECONDS) == null, "a2 waits for a1");

        queue.complete(AttemptResult.done(started.get("a1"), Blob.of(new byte[]{1})));
        final long finished = System.nanoTime();
        final Attempt a2 = take();
        final long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - finished);

        assertEquals("a2", a2.task().id().value());
        assertTrue(waited >= PAUSE.toMillis() - 20, "a2 after " + waited + " ms");
        assertEquals(TaskStatus.DONE, result("a1").status());
    }

    @Test
    void anotherPayloadUnderAQueuedIdIsRejected() {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        submit(task("t", "a.com"));
        submit(task("t", "a.com"));

        final Task other = new Task(new TaskId("t"), Blob.of(new byte[]{9}), Map.of(TaskQueue.PARTITION_KEY, "a.com"));
        final CompletionException error = assertThrows(CompletionException.class,
            () -> queue.submit(other, request("x")).toCompletableFuture().join());
        assertInstanceOf(IllegalArgumentException.class, error.getCause());
    }

    /**
     * "Add first": waiting tasks of the first lane go before the waiting tasks of the normal one; a first request of
     * a waiting normal task moves it there.
     */
    @Test
    void firstTasksGoBeforeTheOthers() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        submit(task("a", "a.com"));
        submit(task("b", "a.com"));
        submit(task("c", "a.com"));
        final Task first = new Task(new TaskId("d"), Blob.of(new byte[]{4}),
            Map.of(TaskQueue.PARTITION_KEY, "a.com", TaskQueue.PRIORITY, TaskQueue.FIRST));
        submit(first);
        final Task moved = new Task(new TaskId("c"), Blob.of("c".getBytes(StandardCharsets.UTF_8)),
            Map.of(TaskQueue.PARTITION_KEY, "a.com", TaskQueue.PRIORITY, TaskQueue.FIRST));
        queue.submit(moved, request("c-first")).toCompletableFuture().join();

        final List<String> order = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            final Attempt attempt = take();
            order.add(attempt.task().id().value());
            queue.complete(AttemptResult.done(attempt, Blob.of(new byte[0]))).toCompletableFuture().join();
        }
        assertEquals(List.of("a", "d", "c", "b"), order);
        assertEquals(result("c"), result("c-first"));
    }

    /**
     * Requests of the same task in the partition: one attempt, the result to each of them.
     */
    @Test
    void requestsOfTheSameTaskAreDoneOnce() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        final Task task = Task.of(Blob.of(new byte[]{7}), Map.of(TaskQueue.PARTITION_KEY, "a.com"));
        queue.submit(task, request("r1")).toCompletableFuture().join();
        queue.submit(task, request("r2")).toCompletableFuture().join();

        queue.complete(AttemptResult.done(take(), Blob.of(new byte[0]))).toCompletableFuture().join();
        assertTrue(ready.poll(200, TimeUnit.MILLISECONDS) == null, "one attempt");
        assertEquals(result("r1"), result("r2"));
    }

    /**
     * A receiver fails: the final result is not taken - the worker repeats it until the delivery succeeds.
     */
    @Test
    void completeFailsUntilTheResultIsDelivered() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        final AtomicInteger calls = new AtomicInteger();
        queue.onResult((result, requests) -> calls.incrementAndGet() < 3
            ? CompletableFuture.failedFuture(new IllegalStateException("broker is down"))
            : CompletableFuture.completedFuture(null));
        submit(task("t", null));
        final AttemptResult done = AttemptResult.done(take(), Blob.of(new byte[0]));

        assertThrows(CompletionException.class, () -> queue.complete(done).toCompletableFuture().join());
        assertThrows(CompletionException.class, () -> queue.complete(done).toCompletableFuture().join());
        queue.complete(done).toCompletableFuture().join();

        assertEquals(3, calls.get());
        assertEquals(TaskStatus.DONE, result("t").status());
        queue.complete(done).toCompletableFuture().join();
        assertEquals(3, calls.get(), "a repeated result of a finished task is ignored");
    }

    /**
     * Attempts exhausted by the deadline while the receiver is down: the failure is decided again until delivered.
     */
    @Test
    void resultOfADeadlineIsDecidedAgainUntilDelivered() throws InterruptedException {
        start(new QueueSettings(1, Duration.ofMillis(300)), DelayPolicy.NONE);
        final AtomicInteger calls = new AtomicInteger();
        final CompletableFuture<TaskResult> delivered = new CompletableFuture<>();
        queue.onResult((result, requests) -> {
            if (calls.incrementAndGet() < 3) {
                return CompletableFuture.failedFuture(new IllegalStateException("broker is down"));
            }
            delivered.complete(result);
            return CompletableFuture.completedFuture(null);
        });
        submit(task("t", "a.com"));

        assertEquals(TaskStatus.FAILED, delivered.orTimeout(WAIT.toMillis(), TimeUnit.MILLISECONDS).join().status());
        Thread.sleep(300);
        assertEquals(3, calls.get(), "delivered once it succeeded");
    }

    /**
     * The worker never answers (its node is gone): after the attempt timeout the attempt is handed out again.
     */
    @Test
    void attemptWithoutAResultIsHandedOutAgainAfterTheTimeout() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMillis(300)), DelayPolicy.NONE);
        submit(task("t", "a.com"));

        assertEquals(1, take().number());
        assertEquals(2, take().number());
    }

    /**
     * The entity stops (its node is gone, a rebalance) and recovers from the journal and snapshots: the attempt in
     * progress is not handed out again and takes its result; the pause, the waiting tasks and their requests survive.
     */
    @Test
    void stateSurvivesARestartOfThePartition() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.fixed(PAUSE));
        for (int i = 1; i <= 5; i++) {
            submit(task("a" + i, "a.com"));
        }
        final Attempt a1 = take();
        restart("a.com");
        assertTrue(ready.poll(500, TimeUnit.MILLISECONDS) == null, "the attempt in progress is not handed out again");

        queue.complete(AttemptResult.done(a1, Blob.of(new byte[]{1})));
        assertEquals(TaskStatus.DONE, result("a1").status());
        final Attempt a2 = take();
        assertEquals("a2", a2.task().id().value());

        restart("a.com");
        queue.complete(AttemptResult.done(a2, Blob.of(new byte[]{2})));
        assertEquals(TaskStatus.DONE, result("a2").status());
        assertEquals("a3", take().task().id().value());
    }

    /**
     * An empty partition stays for the idle timeout - a task coming within it finds it in memory - then stops and
     * leaves nothing behind: its journal is erased, its slots cleared. The next task of the key starts it from
     * nothing, above the slots it used before.
     */
    @Test
    void emptyPartitionStaysForTheIdleTimeoutThenStopsAndErasesItsJournal() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        submit(task("a1", "a.com"));
        queue.complete(AttemptResult.done(take(), Blob.of(new byte[0])));
        result("a1");
        final String entity = PartitionEntity.entityId(new TaskId("-"), Map.of(TaskQueue.PARTITION_KEY, "a.com"));

        Thread.sleep(IDLE.toMillis() / 2);
        assertTrue(entities().contains(entity), "still there within the idle timeout");

        awaitStopped(entity);
        assertEquals(List.of(), events(entity), "the events are erased");
        assertEquals(List.of(), snapshots(entity), "the snapshots are erased");
        assertTrue(store.isEmpty(), "the slots cleared, the requests removed");

        submit(task("a2", "a.com"));
        queue.complete(AttemptResult.done(take(), Blob.of(new byte[0])));
        assertEquals(TaskStatus.DONE, result("a2").status());
        final PartitionEvent.Queued queued = (PartitionEvent.Queued) events(entity).getFirst();
        assertTrue(queued.base() > 0 && queued.slot().seq() == queued.base(), "above the erased slots: " + queued);
    }

    /**
     * An independent task is a partition of its own ({@code t:<task id>}): erased after it finished. The same payload
     * later is a new run from attempt 1; a result of the earlier run repeated late (the worker repeats a result until
     * it is taken) is ignored.
     */
    @Test
    void lateResultOfAnEarlierRunDoesNotFinishTheNextOne() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        submit(task("t", null));
        final AttemptResult earlier = AttemptResult.done(take(), Blob.of(new byte[]{1}));
        queue.complete(earlier).toCompletableFuture().join();
        result("t");
        awaitStopped(PartitionEntity.entityId(new TaskId("t"), Map.of()));
        results.clear();

        submit(task("t", null));
        final Attempt next = take();
        assertEquals(1, next.number());
        queue.complete(earlier).toCompletableFuture().join();
        Thread.sleep(300);
        assertNull(future("t").getNow(null), "the earlier result is ignored");

        queue.complete(AttemptResult.done(next, Blob.of(new byte[]{2}))).toCompletableFuture().join();
        assertEquals(TaskStatus.DONE, result("t").status());
    }

    /**
     * A partition busy delivering a result holds the commands that come in its stash; above its capacity they are
     * refused at once, not dropped.
     */
    @Test
    void commandsAboveTheStashAreRefused() throws InterruptedException {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE, "task-grid.queue.pekko.stash-capacity = 2");
        final CompletableFuture<Void> receiver = new CompletableFuture<>();
        queue.onResult((result, requests) -> receiver);
        submit(task("a1", "a.com"));
        queue.complete(AttemptResult.done(take(), Blob.of(new byte[0])));
        Thread.sleep(200);

        final List<CompletableFuture<Void>> waiting = new ArrayList<>();
        for (int i = 2; i <= 3; i++) {
            waiting.add(queue.submit(task("a" + i, "a.com"), request("a" + i)).toCompletableFuture());
        }
        Thread.sleep(200);
        final CompletionException refused = assertThrows(CompletionException.class,
            () -> queue.submit(task("a4", "a.com"), request("a4")).toCompletableFuture().join());
        assertInstanceOf(IllegalStateException.class, refused.getCause());
        assertTrue(refused.getCause().getMessage().startsWith(PartitionEntity.BUSY), refused.getCause().getMessage());

        receiver.complete(null);
        waiting.forEach(CompletableFuture::join);
    }

    /**
     * Events and snapshots of an older journal, without the fields added since, are read with their defaults.
     */
    @Test
    void olderJournalIsRead() throws Exception {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        final ObjectMapper mapper = JacksonObjectMapperProvider.get(Adapter.toClassic(testKit.system()))
            .getOrCreate("jackson-cbor", Optional.empty());
        final Map<String, Object> slot = Map.of("lane", 1, "seq", 3);
        final PartitionEvent.Started started = mapper.readValue(mapper.writeValueAsBytes(
            Map.of("taskId", "a", "slot", slot, "attempt", 2, "deadline", 5)), PartitionEvent.Started.class);
        assertEquals(new PartitionEvent.Started(new TaskId("a"), new Slot(1, 3), 2, 5, 0), started);
        final PartitionEvent.Queued queued = mapper.readValue(mapper.writeValueAsBytes(
            Map.of("taskId", "a", "slot", slot)), PartitionEvent.Queued.class);
        assertEquals(new PartitionEvent.Queued(new TaskId("a"), new Slot(1, 3), null, 0), queued);
        final PartitionSnapshot snapshot = mapper.readValue(mapper.writeValueAsBytes(Map.of(
                "lanes", List.of(Map.of("head", 0, "tail", 0), Map.of("head", 3, "tail", 5)),
                "current", Map.of("taskId", "a", "slot", slot, "attempt", 1, "running", true, "deadline", 5),
                "resumeAt", 7)),
            PartitionSnapshot.class);
        assertEquals(new PartitionSnapshot(List.of(new PartitionSnapshot.Lane(0, 0, null), new PartitionSnapshot.Lane(3, 5, null)),
            new PartitionSnapshot.Current(new TaskId("a"), new Slot(1, 3), 1, true, 5, 0), 7, null, 0), snapshot);
    }

    private void awaitStopped(String entity) throws InterruptedException {
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (entities().contains(entity)) {
            assertTrue(System.nanoTime() < deadline, "not stopped within " + WAIT);
            Thread.sleep(100);
        }
        Thread.sleep(200);
    }

    private List<Object> events(String entity) {
        return PersistenceTestKit.create(testKit.system())
            .persistedInStorage(PersistenceId.of(PartitionEntity.TYPE_KEY.name(), entity).id());
    }

    private List<Pair<SnapshotMeta, Object>> snapshots(String entity) {
        return SnapshotTestKit.create(testKit.system()).persistedInStorage(PersistenceId.of(PartitionEntity.TYPE_KEY.name(), entity).id());
    }

    /**
     * The whole flow with a worker: tasks of a key in order, keys in parallel, all results back.
     */
    @Test
    void tasksGoThroughTheDispatcherToTheWorkerAndBack() {
        start(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);
        final Map<String, ConcurrentLinkedQueue<String>> order = new ConcurrentHashMap<>();
        final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            Dispatcher.connect(queue, new LocalWorker(Map.of(new Kind("echo"), attempt -> {
                order.computeIfAbsent(attempt.task().meta().get(TaskQueue.PARTITION_KEY), k -> new ConcurrentLinkedQueue<>())
                    .add(attempt.task().id().value());
                return attempt.task().payload();
            }), executor));
            final Map<String, List<String>> submitted = new HashMap<>();
            final List<String> ids = new ArrayList<>();
            for (int i = 0; i < 60; i++) {
                final String key = "key-" + (i % 6);
                final String id = "task-" + i;
                final Map<String, String> meta = Map.of(Worker.KIND, "echo", TaskQueue.PARTITION_KEY, key);
                submit(new Task(new TaskId(id), Blob.of(id.getBytes(StandardCharsets.UTF_8)), meta));
                submitted.computeIfAbsent(key, k -> new ArrayList<>()).add(id);
                ids.add(id);
            }
            for (String id : ids) {
                assertEquals(TaskStatus.DONE, result(id).status());
            }
            submitted.forEach((key, list) -> assertEquals(list, List.copyOf(order.get(key))));
        } finally {
            executor.shutdownNow();
        }
    }

    private void start(QueueSettings settings, DelayPolicy delay) {
        start(settings, delay, "");
    }

    private void start(
        QueueSettings settings,
        DelayPolicy delay,
        String overrides
    ) {
        testKit = ActorTestKit.create("queue", ConfigFactory.parseString(overrides).withFallback(config()));
        queue = PekkoTaskQueue.start(testKit.system(), settings, delay, store);
        queue.onReady(ready::add);
        queue.onResult((result, requests) -> {
            requests.forEach(request -> future(request.id().id().value()).complete(result));
            return CompletableFuture.completedFuture(null);
        });
        final Cluster cluster = Cluster.get(testKit.system());
        cluster.manager().tell(Join.create(cluster.selfMember().address()));
    }

    /**
     * Stops the entity of the key; remembered, it is started again and recovers.
     */
    private void restart(String key) throws InterruptedException {
        ClusterSharding.get(testKit.system())
            .entityRefFor(PartitionEntity.TYPE_KEY, PartitionEntity.entityId(new TaskId("-"), Map.of(TaskQueue.PARTITION_KEY, key)))
            .tell(new PartitionEntity.Stop());
        Thread.sleep(300);
    }

    private Set<String> entities() {
        final TestProbe<ShardRegion.CurrentShardRegionState> probe = testKit.createTestProbe();
        ClusterSharding.get(testKit.system()).shardState().tell(new GetShardRegionState(PartitionEntity.TYPE_KEY, probe.ref()));
        return probe.receiveMessage().getShards().stream()
            .flatMap(shard -> shard.getEntityIds().stream())
            .collect(Collectors.toSet());
    }

    private void submit(Task task) {
        queue.submit(task, request(task.id().value())).toCompletableFuture().join();
    }

    private Attempt take() throws InterruptedException {
        final Attempt attempt = ready.poll(WAIT.toSeconds(), TimeUnit.SECONDS);
        assertNotNull(attempt, "no attempt within " + WAIT);
        return attempt;
    }

    /**
     * The result for the request with the id.
     */
    private TaskResult result(String id) {
        return future(id).orTimeout(WAIT.toMillis(), TimeUnit.MILLISECONDS).join();
    }

    private CompletableFuture<TaskResult> future(String requestId) {
        return results.computeIfAbsent(requestId, id -> new CompletableFuture<>());
    }

    private static Request request(String id) {
        return Request.of(new RequestId(new ClientId("test"), new ConsumerId("0"), new ClientTaskId(id)));
    }

    private static Task task(String id, String key) {
        final Map<String, String> meta = key == null
            ? Map.of()
            : Map.of(TaskQueue.PARTITION_KEY, key);
        return new Task(new TaskId(id), Blob.of(id.getBytes(StandardCharsets.UTF_8)), meta);
    }

    private static Config config() {
        return ConfigFactory.parseString("""
                pekko.actor.provider = cluster
                pekko.remote.artery.canonical.hostname = 127.0.0.1
                pekko.remote.artery.canonical.port = 0
                pekko.loggers = ["org.apache.pekko.event.slf4j.Slf4jLogger"]
                pekko.logging-filter = "org.apache.pekko.event.slf4j.Slf4jLoggingFilter"
                # every message is serialized, also the local ones: what goes between nodes must
                pekko.actor.serialize-messages = on
                pekko.cluster.jmx.multi-mbeans-in-same-jvm = on
                pekko.log-dead-letters = off
                pekko.cluster.sharding.entity-restart-backoff = 100ms
                task-grid.queue.pekko.redeliver-after = 100ms
                task-grid.queue.pekko.snapshot-every = 3
                task-grid.queue.pekko.idle-timeout = 1s
                """)
            .withFallback(PersistenceTestKitPlugin.getInstance().config())
            .withFallback(PersistenceTestKitSnapshotPlugin.config())
            .withFallback(ConfigFactory.load());
    }
}
