package io.github.deripas.taskgrid.queue.partition;

import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.queue.memory.MemoryTaskStore;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent.Ended;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent.Queued;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent.Started;
import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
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
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The state machine with time as a parameter: commands decide, {@link Partition#apply} changes the state. The test
 * plays the engine: carries out the decisions on a {@link MemoryTaskStore}, reads what the partition needs.
 */
class PartitionTest {
    private static final long T0 = 1_000_000;
    private static final Duration PAUSE = Duration.ofSeconds(1);
    private static final Duration TIMEOUT = Duration.ofMinutes(1);
    private static final QueueSettings SETTINGS = new QueueSettings(3, TIMEOUT);
    private static final PartitionKey KEY = new PartitionKey("a.com");
    private static final int PREFETCH = 2;

    private final MemoryTaskStore store = new MemoryTaskStore();
    private final List<PartitionEvent> journal = new ArrayList<>();
    private final List<Delivered> delivered = new ArrayList<>();
    private final Partition partition = partition(DelayPolicy.NONE);

    @Test
    void runsTasksOneAtATimeInOrder() {
        submit(partition, "a");
        submit(partition, "b");
        assertEquals(List.of("a#1"), started());

        run(partition, partition.completed(done("a", 1), T0));
        assertEquals(List.of("a#1", "b#1"), started());
        assertEquals(TaskStatus.DONE, results().getFirst().status());

        run(partition, partition.completed(done("b", 1), T0));
        assertTrue(partition.isIdle(T0));
        assertTrue(store.isEmpty(), "the slots are released, the requests removed");
    }

    @Test
    void commandsDoNotChangeTheState() {
        final Submission first = partition.submit(task("a"), request("a"), List.of(), T0);
        assertEquals(first, partition.submit(task("a"), request("a"), List.of(), T0));
        assertEquals(List.of(new Queued(new TaskId("a"), new Slot(1, 0), null),
            new Started(new TaskId("a"), new Slot(1, 0), 1, T0 + 60_000)), first.events());
        assertEquals(List.of(new StoredRequest(request("a"), new Slot(1, 0), task("a").payload().hash())), first.requests());
    }

    @Test
    void finalResultGoesWithTheStepNotWithTheEvents() {
        submit(partition, "a");
        final Step step = partition.completed(done("a", 1), T0);

        assertEquals(List.of(new Ended(new TaskId("a"), 1, true, T0)), step.events());
        assertEquals(new TaskId("a"), step.finished().result().taskId());
        assertEquals(new Slot(1, 0), step.finished().slot());
        assertNull(partition.completed(retry("a", 1, "io"), T0).finished(), "a retry finishes nothing");
    }

    @Test
    void retriesUntilAttemptsAreExhausted() {
        submit(partition, "a");
        run(partition, partition.completed(retry("a", 1, "io"), T0));
        run(partition, partition.completed(retry("a", 2, "io"), T0));
        run(partition, partition.completed(retry("a", 3, "timeout"), T0));

        assertEquals(List.of("a#1", "a#2", "a#3"), started());
        final TaskResult result = results().getFirst();
        assertEquals(TaskStatus.FAILED, result.status());
        assertEquals("attempts exhausted, last error: timeout", result.error());
        assertEquals("3", result.meta().get(TaskQueue.ATTEMPTS));
    }

    @Test
    void failedAttemptFailsTheTaskAtOnce() {
        submit(partition, "a");
        run(partition, partition.completed(AttemptResult.failed(new Attempt(task("a"), 1), "bad url"), T0));

        assertEquals(List.of("a#1"), started());
        assertEquals("bad url", results().getFirst().error());
    }

    @Test
    void sameRequestIsNotQueuedTwiceAndAnotherPayloadIsAnError() {
        submit(partition, "a");
        assertEquals(Submission.NONE, partition.submit(task("a"), request("a"), written("a"), T0));
        final Task other = new Task(new TaskId("a"), Blob.of(new byte[]{9}), Map.of());
        assertThrows(IllegalArgumentException.class, () -> partition.submit(other, request("x"), written("a"), T0));
    }

    /**
     * Several requests of one task: done once, the result goes to all of them.
     */
    @Test
    void requestsOfTheSameTaskShareItsResult() {
        submit(partition, "a");
        final Request other = new Request(id("other", "r1"), Map.of("reply-to", "q"));
        assertEquals(List.of(), partition.submit(task("a"), other, written("a"), T0).events(), "a request joins without events");
        submit(partition, task("a"), other);
        assertEquals(Submission.NONE, partition.submit(task("a"), other, written("a"), T0), "a retried request joins once");

        run(partition, partition.completed(done("a", 1), T0));

        assertEquals(List.of("a#1"), started());
        assertEquals(List.of(request("a"), other), delivered.getFirst().requests());
    }

    /**
     * The id of a request is of its client: the same id with another task is another request of the client.
     */
    @Test
    void requestWithAnotherTaskIsAnotherRequest() {
        submit(partition, "a");
        submit(partition, task("b"), request("a"));
        run(partition, partition.completed(done("a", 1), T0));
        run(partition, partition.completed(done("b", 1), T0));

        assertEquals(List.of(new TaskId("a"), new TaskId("b")), results().stream().map(TaskResult::taskId).toList());
    }

    @Test
    void requestAfterItsTaskFinishedIsANewTask() {
        submit(partition, "a");
        run(partition, partition.completed(done("a", 1), T0));
        submit(partition, "a");

        assertEquals(List.of("a#1", "a#1"), started());
    }

    /**
     * "Add first": a task of the first lane goes before the waiting tasks of the normal one; in order within a lane.
     */
    @Test
    void firstLaneGoesBeforeTheNormalOne() {
        submit(partition, "a");
        submit(partition, "b");
        submit(partition, first("c"), request("c"));
        submit(partition, first("d"), request("d"));

        for (String id : List.of("a", "c", "d", "b")) {
            run(partition, partition.completed(done(id, 1), T0));
        }
        assertEquals(List.of("a#1", "c#1", "d#1", "b#1"), started());
        assertTrue(store.isEmpty());
    }

    /**
     * A request of the first lane for a task waiting in the normal one moves the task with all its requests; the slot
     * it left is empty.
     */
    @Test
    void firstRequestMovesAWaitingTask() {
        submit(partition, "a");
        submit(partition, "b");
        submit(partition, "c");
        final Request urgent = Request.of(id("other", "c-first"));
        final Submission moved = partition.submit(first("c"), urgent, written("c"), T0);
        assertEquals(new Slot(1, 2), moved.moved());
        assertEquals(new Slot(0, 0), moved.put().slot());
        submit(partition, first("c"), urgent);

        for (String id : List.of("a", "c", "b")) {
            run(partition, partition.completed(done(id, 1), T0));
        }
        assertEquals(List.of("a#1", "c#1", "b#1"), started());
        assertEquals(List.of(request("c"), urgent), delivered.get(1).requests());
        assertTrue(partition.isIdle(T0));
        assertTrue(store.isEmpty());
    }

    @Test
    void normalRequestJoinsATaskOfTheFirstLane() {
        submit(partition, "a");
        submit(partition, first("b"), request("b"));
        final Submission joined = partition.submit(task("b"), request("b2"), written("b"), T0);

        assertEquals(List.of(), joined.events());
        assertEquals(new Slot(0, 0), joined.requests().getFirst().slot());
    }

    /**
     * A partition reads ahead at most {@code PREFETCH} tasks of a lane; the rest are read as the head moves.
     */
    @Test
    void headIsReadFromTheStoreAhead() {
        for (int i = 0; i < 7; i++) {
            submit(partition, "t" + i);
        }
        for (int i = 0; i < 7; i++) {
            run(partition, partition.completed(done("t" + i, 1), T0));
        }
        assertEquals(List.of("t0#1", "t1#1", "t2#1", "t3#1", "t4#1", "t5#1", "t6#1"), started());
        assertTrue(store.isEmpty());
    }

    @Test
    void staleRequestsAreRemovedAndDoNotGetTheResult() {
        final StoredRequest stale = new StoredRequest(request("old"), new Slot(1, 5), task("a").payload().hash());
        store.putRequests(KEY, new TaskId("a"), List.of(stale));
        final Submission submission = partition.submit(task("a"), request("a"), written("a"), T0);
        assertEquals(List.of(stale.request().id()), submission.stale());

        submit(partition, "a");
        run(partition, partition.completed(done("a", 1), T0));
        assertEquals(List.of(request("a")), delivered.getFirst().requests());
        assertTrue(store.isEmpty());
    }

    @Test
    void unknownPriorityIsAnError() {
        final Task task = new Task(new TaskId("a"), Blob.of(new byte[0]), Map.of(TaskQueue.PRIORITY, "7"));
        assertThrows(IllegalArgumentException.class, () -> partition.submit(task, request("a"), List.of(), T0));
    }

    @Test
    void nextTaskWaitsForThePauseAfterTheResult() {
        final Partition paused = partition(DelayPolicy.fixed(PAUSE));
        submit(paused, "a");
        submit(paused, "b");
        run(paused, paused.completed(done("a", 1), T0 + 100));

        assertEquals(List.of("a#1"), started());
        assertEquals(T0 + 100 + PAUSE.toMillis(), paused.nextDeadline());
        assertEquals(Step.NONE, paused.tick(T0 + 100 + PAUSE.toMillis() - 1));

        run(paused, paused.tick(T0 + 100 + PAUSE.toMillis()));
        assertEquals(List.of("a#1", "b#1"), started());
    }

    @Test
    void retryWaitsForThePauseToo() {
        final Partition paused = partition(DelayPolicy.fixed(PAUSE));
        submit(paused, "a");
        run(paused, paused.completed(retry("a", 1, "busy"), T0));
        assertEquals(List.of("a#1"), started());

        run(paused, paused.tick(T0 + PAUSE.toMillis()));
        assertEquals(List.of("a#1", "a#2"), started());
    }

    /**
     * The pause holds the partition even when it has nothing to do: a task of the key submitted during the pause waits.
     */
    @Test
    void pauseOutlivesTheLastTask() {
        final Partition paused = partition(DelayPolicy.fixed(PAUSE));
        submit(paused, "a");
        run(paused, paused.completed(done("a", 1), T0));
        assertTrue(paused.isEmpty());
        assertFalse(paused.isIdle(T0), "empty, but the pause lasts");

        submit(paused, task("b"), request("b"), T0 + 10);
        assertEquals(List.of("a#1"), started());
        run(paused, paused.tick(T0 + PAUSE.toMillis()));
        assertEquals(List.of("a#1", "b#1"), started());
    }

    @Test
    void independentTaskHasNoPause() {
        final Partition independent = new Partition(null, SETTINGS, DelayPolicy.fixed(PAUSE), PREFETCH);
        submit(independent, "a");
        run(independent, independent.completed(done("a", 1), T0));

        assertTrue(independent.isIdle(T0));
    }

    /**
     * No result by the deadline (the worker is gone): the attempt counts as RETRY; its late result is ignored.
     */
    @Test
    void attemptWithoutAResultInTimeIsRetried() {
        submit(partition, "a");
        assertEquals(T0 + TIMEOUT.toMillis(), partition.nextDeadline());
        assertEquals(Step.NONE, partition.tick(T0 + TIMEOUT.toMillis() - 1));

        run(partition, partition.tick(T0 + TIMEOUT.toMillis()));
        assertEquals(List.of("a#1", "a#2"), started());
        assertEquals(Step.NONE, partition.completed(done("a", 1), T0 + TIMEOUT.toMillis() + 1));

        run(partition, partition.completed(done("a", 2), T0 + TIMEOUT.toMillis() + 2));
        assertEquals("2", results().getFirst().meta().get(TaskQueue.ATTEMPTS));
    }

    @Test
    void ignoresResultsOfAttemptsNotInProgress() {
        submit(partition, "a");
        run(partition, partition.completed(retry("a", 1, "io"), T0));

        assertEquals(Step.NONE, partition.completed(done("a", 1), T0));
        assertEquals(Step.NONE, partition.completed(done("other", 2), T0));
    }

    /**
     * The journal replayed into a new partition gives the same state, whatever the clock and the settings are then;
     * the tasks are read from the store again.
     */
    @Test
    void replayRestoresTheState() {
        final Partition paused = partition(DelayPolicy.fixed(PAUSE));
        submit(paused, "a");
        submit(paused, "b");
        submit(paused, first("c"), request("c"));
        submit(paused, task("b"), request("b2"));
        run(paused, paused.completed(done("a", 1), T0));

        final Partition restored = new Partition(KEY, new QueueSettings(1, Duration.ofSeconds(1)), DelayPolicy.NONE, PREFETCH);
        journal.forEach(restored::apply);
        assertEquals(paused.snapshot(), restored.snapshot());
        assertFalse(restored.isEmpty(), "not known before the store is read");

        settle(restored, T0);
        final long resume = T0 + PAUSE.toMillis();
        assertEquals(List.of(new Started(new TaskId("c"), new Slot(0, 0), 1, resume + TIMEOUT.toMillis())), paused.tick(resume).events());
        assertEquals(List.of(new Started(new TaskId("c"), new Slot(0, 0), 1, resume + 1_000)), restored.tick(resume).events());
    }

    /**
     * After a recovery the task in progress is read from the store: its retry is handed out with the payload.
     */
    @Test
    void snapshotRestoresTheState() {
        final Partition paused = partition(DelayPolicy.fixed(PAUSE));
        submit(paused, "a");
        submit(paused, "b");
        submit(paused, "c");
        run(paused, paused.completed(retry("a", 1, "io"), T0));

        final Partition restored = Partition.restore(KEY, SETTINGS, DelayPolicy.fixed(PAUSE), PREFETCH, paused.snapshot());
        assertEquals(paused.snapshot(), restored.snapshot());
        assertEquals(new Read(1, 0, 1, 1, true), restored.need(), "the task in progress first");
        settle(restored, T0);

        assertEquals(Submission.NONE, restored.submit(task("b"), request("b"), written("b"), T0), "known requests survive");
        final Step retry = restored.tick(T0 + PAUSE.toMillis());
        assertEquals(paused.tick(T0 + PAUSE.toMillis()), retry);
        run(restored, retry);
        assertEquals(task("a"), restored.attempt((Started) retry.events().getFirst()).task());
    }

    /**
     * The task waiting for its retry is not in the store after a recovery: it cannot be handed out, it fails.
     */
    @Test
    void taskInProgressLostFromTheStoreFails() {
        final Partition paused = partition(DelayPolicy.fixed(PAUSE));
        submit(paused, "a");
        run(paused, paused.completed(retry("a", 1, "io"), T0));
        store.release(KEY, 1, 0, 1);

        final Partition restored = Partition.restore(KEY, SETTINGS, DelayPolicy.fixed(PAUSE), PREFETCH, paused.snapshot());
        settle(restored, T0);
        run(restored, restored.tick(T0 + PAUSE.toMillis()));

        assertEquals("task is lost from the store", results().getFirst().error());
        assertTrue(restored.isIdle(T0 + PAUSE.toMillis()));
    }

    private Partition partition(DelayPolicy delay) {
        return new Partition(KEY, SETTINGS, delay, PREFETCH);
    }

    private void submit(Partition target, String id) {
        submit(target, task(id), request(id));
    }

    private void submit(
        Partition target,
        Task task,
        Request request
    ) {
        submit(target, task, request, T0);
    }

    /**
     * Carries out the submission in the order of {@link Submission}.
     */
    private void submit(
        Partition target,
        Task task,
        Request request,
        long now
    ) {
        final Submission submission = target.submit(task, request, written(task.id().value()), now);
        store.removeRequests(KEY, task.id(), submission.stale());
        if (submission.put() != null) {
            store.put(KEY, submission.put().slot(), submission.put().task());
        }
        apply(target, submission.events());
        if (submission.put() != null) {
            target.added(submission.put());
        }
        store.putRequests(KEY, task.id(), submission.requests());
        if (submission.moved() != null) {
            store.remove(KEY, submission.moved());
        }
        settle(target, now);
    }

    private void run(Partition target, Step step) {
        if (step.finished() != null) {
            final TaskId taskId = step.finished().result().taskId();
            final List<StoredRequest> requests = written(taskId.value()).stream()
                .filter(request -> request.slot().equals(step.finished().slot()))
                .toList();
            delivered.add(new Delivered(step.finished().result(), requests.stream().map(StoredRequest::request).toList()));
            store.removeRequests(KEY, taskId, requests.stream().map(request -> request.request().id()).toList());
        }
        apply(target, step.events());
        settle(target, T0);
    }

    /**
     * Reads what the partition needs, decides again, releases the done slots.
     */
    private void settle(Partition target, long now) {
        for (Read read = target.need(); read != null; read = target.need()) {
            target.loaded(read, store.read(KEY, read.lane(), read.from(), read.to(), read.limit()).toCompletableFuture().join());
            run(target, target.tick(now));
        }
        target.release().forEach(release -> store.release(KEY, release.lane(), release.from(), release.to()));
    }

    private void apply(Partition target, List<PartitionEvent> events) {
        events.forEach(target::apply);
        journal.addAll(events);
    }

    private List<StoredRequest> written(String taskId) {
        return store.requests(KEY, new TaskId(taskId)).toCompletableFuture().join();
    }

    private List<String> started() {
        return journal.stream()
            .filter(e -> e instanceof Started)
            .map(e -> ((Started) e).taskId() + "#" + ((Started) e).attempt())
            .toList();
    }

    private List<TaskResult> results() {
        return delivered.stream().map(Delivered::result).toList();
    }

    private static AttemptResult done(String id, int number) {
        return AttemptResult.done(new Attempt(task(id), number), Blob.of(new byte[0]));
    }

    private static AttemptResult retry(String id, int number, String error) {
        return AttemptResult.retry(new Attempt(task(id), number), error);
    }

    private static Task task(String id) {
        return new Task(new TaskId(id), Blob.of(id.getBytes(StandardCharsets.UTF_8)), Map.of());
    }

    private static Task first(String id) {
        return new Task(new TaskId(id), Blob.of(id.getBytes(StandardCharsets.UTF_8)), Map.of(TaskQueue.PRIORITY, TaskQueue.FIRST));
    }

    private static Request request(String id) {
        return Request.of(id("client", id));
    }

    private static RequestId id(String client, String id) {
        return new RequestId(new ClientId(client), new ConsumerId("0"), new ClientTaskId(id));
    }

    private record Delivered(
        TaskResult result,
        List<Request> requests
    ) {
    }
}
