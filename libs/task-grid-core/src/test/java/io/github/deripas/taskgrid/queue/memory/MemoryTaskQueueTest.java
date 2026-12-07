package io.github.deripas.taskgrid.queue.memory;

import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.TaskQueue;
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
import io.github.deripas.taskgrid.worker.Worker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MemoryTaskQueueTest {
    private static final Duration PAUSE = Duration.ofMillis(200);

    private final List<Attempt> assigned = new CopyOnWriteArrayList<>();
    private final MemoryTaskQueue queue = new MemoryTaskQueue(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE);

    @BeforeEach
    void subscribe() {
        queue.onReady(assigned::add);
    }

    @AfterEach
    void close() {
        queue.close();
    }

    @Test
    void resubmissionWithTheSamePayloadIsNotQueuedAgain() {
        submit(task("t", "payload"));
        submit(task("t", "payload"));

        assertEquals(1, assigned.size());
    }

    @Test
    void anotherPayloadUnderAQueuedIdIsAnError() {
        submit(task("t", "payload"));

        final CompletionException error = assertThrows(CompletionException.class, () -> submit(task("t", "other")));
        assertInstanceOf(IllegalArgumentException.class, error.getCause());
        assertEquals(1, assigned.size());
    }

    @Test
    void idIsFreeAgainOnceTheTaskIsFinished() {
        submit(task("t", "payload"));
        queue.complete(AttemptResult.done(assigned.getFirst(), Blob.of(new byte[0])));

        submit(task("t", "other"));
        assertEquals(2, assigned.size());
    }

    @Test
    void requestsOfTheSameTaskAreDoneOnceAndAllGetTheResult() {
        final List<List<Request>> finished = new ArrayList<>();
        queue.onResult((result, requests) -> {
            finished.add(requests);
            return CompletableFuture.completedFuture(null);
        });
        final Task task = Task.of(Blob.of("payload".getBytes(StandardCharsets.UTF_8)), Map.of());
        submit(task, request("r1"));
        submit(task, request("r2"));
        assertEquals(1, assigned.size());

        queue.complete(AttemptResult.done(assigned.getFirst(), Blob.of(new byte[0])));
        assertEquals(List.of(List.of(request("r1"), request("r2"))), finished);
    }

    @Test
    void finalResultGoesToTheCallbacks() {
        final List<TaskResult> first = new ArrayList<>();
        final List<TaskResult> second = new ArrayList<>();
        queue.onResult((result, requests) -> {
            first.add(result);
            return CompletableFuture.completedFuture(null);
        });
        queue.onResult((result, requests) -> {
            second.add(result);
            throw new IllegalStateException("a failing callback does not stop the others");
        });
        submit(task("t", "payload"));
        queue.complete(AttemptResult.retry(assigned.getFirst(), "busy"));
        assertEquals(List.of(), first);

        queue.complete(AttemptResult.done(assigned.get(1), Blob.of(new byte[0])));

        assertEquals(1, first.size());
        assertEquals(TaskStatus.DONE, first.getFirst().status());
        assertEquals("2", first.getFirst().meta().get(TaskQueue.ATTEMPTS));
        assertEquals(first, second);
    }

    /**
     * The queue serializes by the partition key only; the affinity key is about where attempts run.
     */
    @Test
    void onlyThePartitionKeySerializesTasks() {
        submit(new Task(new TaskId("p1"), Blob.of(new byte[0]), Map.of(TaskQueue.PARTITION_KEY, "a.com")));
        submit(new Task(new TaskId("p2"), Blob.of(new byte[0]), Map.of(TaskQueue.PARTITION_KEY, "a.com")));
        submit(new Task(new TaskId("w1"), Blob.of(new byte[0]), Map.of(Worker.AFFINITY_KEY, "b.com")));
        submit(new Task(new TaskId("w2"), Blob.of(new byte[0]), Map.of(Worker.AFFINITY_KEY, "b.com")));

        assertEquals(List.of("p1", "w1", "w2"), assigned.stream().map(a -> a.task().id().value()).toList());
    }

    /**
     * The queue is usable without a worker: a client takes the ready attempts and completes them itself.
     */
    @Test
    void nextTaskOfAKeyWaitsForThePauseWhileOtherKeysDoNot() throws InterruptedException {
        try (MemoryTaskQueue paused = new MemoryTaskQueue(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.fixed(PAUSE))) {
            final BlockingQueue<Attempt> ready = new LinkedBlockingQueue<>();
            paused.onReady(ready::add);
            paused.submit(new Task(new TaskId("a1"), Blob.of(new byte[0]), Map.of(TaskQueue.PARTITION_KEY, "a.com")), request("a1"));
            paused.submit(new Task(new TaskId("a2"), Blob.of(new byte[0]), Map.of(TaskQueue.PARTITION_KEY, "a.com")), request("a2"));
            paused.complete(AttemptResult.done(ready.take(), Blob.of(new byte[0])));
            final long finished = System.nanoTime();

            paused.submit(new Task(new TaskId("b1"), Blob.of(new byte[0]), Map.of(TaskQueue.PARTITION_KEY, "b.com")), request("b1"));
            paused.submit(new Task(new TaskId("n1"), Blob.of(new byte[0]), Map.of()), request("n1"));
            assertEquals(List.of("b1", "n1"), List.of(ready.take().task().id().value(), ready.take().task().id().value()));

            final Attempt next = ready.poll(5, TimeUnit.SECONDS);
            final long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - finished);
            assertEquals("a2", next.task().id().value());
            assertTrue(waited >= PAUSE.toMillis(), "a2 after " + waited + " ms");
        }
    }

    /**
     * The worker never answers (its node is gone): after the attempt timeout the attempt is handed out again.
     */
    @Test
    void attemptWithoutAResultIsHandedOutAgainAfterTheTimeout() throws InterruptedException {
        try (MemoryTaskQueue timed = new MemoryTaskQueue(new QueueSettings(3, Duration.ofMillis(200)), DelayPolicy.NONE)) {
            final BlockingQueue<Attempt> ready = new LinkedBlockingQueue<>();
            timed.onReady(ready::add);
            timed.submit(task("t", "payload"), request("t"));

            assertEquals(1, ready.take().number());
            final Attempt second = ready.poll(5, TimeUnit.SECONDS);
            assertEquals(2, second.number());
        }
    }

    /**
     * The same payload under another partition key is another task, in another partition - as in the cluster.
     */
    @Test
    void samePayloadUnderAnotherPartitionKeyIsAnotherTask() {
        final Blob payload = Blob.of("payload".getBytes(StandardCharsets.UTF_8));
        submit(new Task(new TaskId("t"), payload, Map.of()));
        submit(new Task(new TaskId("t"), payload, Map.of(TaskQueue.PARTITION_KEY, "a.com")));
        submit(new Task(new TaskId("t"), payload, Map.of(TaskQueue.PARTITION_KEY, "b.com")));

        assertEquals(3, assigned.size());
        assertEquals(List.of(Map.of(), Map.of(TaskQueue.PARTITION_KEY, "a.com"), Map.of(TaskQueue.PARTITION_KEY, "b.com")),
            assigned.stream().map(a -> withoutAttemptId(a.task().meta())).toList());
    }

    /**
     * A receiver that completes each attempt at once (a worker rejecting an unknown kind) with no pause: the next
     * attempt goes out from the same call - one after another, not one call deeper per waiting task.
     */
    @Test
    void attemptsCompletedAtOnceDoNotRecursePerWaitingTask() {
        final int tasks = 20_000;
        try (MemoryTaskQueue rejecting = new MemoryTaskQueue(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.NONE)) {
            final AtomicBoolean open = new AtomicBoolean();
            final List<Attempt> held = new ArrayList<>();
            final AtomicInteger failed = new AtomicInteger();
            rejecting.onResult((result, requests) -> {
                failed.incrementAndGet();
                return CompletableFuture.completedFuture(null);
            });
            rejecting.onReady(attempt -> {
                if (open.get()) {
                    rejecting.complete(AttemptResult.failed(attempt, "rejected: no handler"));
                } else {
                    held.add(attempt);
                }
            });
            for (int i = 0; i < tasks; i++) {
                rejecting.submit(new Task(new TaskId("t" + i), Blob.of(new byte[0]), Map.of(TaskQueue.PARTITION_KEY, "a.com")),
                    request("t" + i));
            }
            open.set(true);
            rejecting.complete(AttemptResult.failed(held.getFirst(), "rejected: no handler"));

            assertEquals(tasks, failed.get());
        }
    }

    /**
     * The timer fires before the pause is over by the clock of the queue (the clock went back, the timer runs on the
     * time of the JVM): it is set again for the same deadline, the partition does not stall.
     */
    @Test
    void timerFiredBeforeTheDeadlineIsSetAgain() throws InterruptedException {
        final MovingClock clock = new MovingClock(System.currentTimeMillis());
        try (MemoryTaskQueue paused = new MemoryTaskQueue(new QueueSettings(3, Duration.ofMinutes(1)), DelayPolicy.fixed(PAUSE), clock)) {
            final BlockingQueue<Attempt> ready = new LinkedBlockingQueue<>();
            paused.onReady(ready::add);
            paused.submit(new Task(new TaskId("a1"), Blob.of(new byte[0]), Map.of(TaskQueue.PARTITION_KEY, "a.com")), request("a1"));
            paused.submit(new Task(new TaskId("a2"), Blob.of(new byte[0]), Map.of(TaskQueue.PARTITION_KEY, "a.com")), request("a2"));
            paused.complete(AttemptResult.done(ready.take(), Blob.of(new byte[0])));
            clock.move(-1_000);

            assertNull(ready.poll(2 * PAUSE.toMillis(), TimeUnit.MILLISECONDS), "the timer fired, the pause is not over by the clock");
            clock.move(1_000 + PAUSE.toMillis());
            final Attempt next = ready.poll(5, TimeUnit.SECONDS);
            assertNotNull(next, "the timer is set again");
            assertEquals("a2", next.task().id().value());
        }
    }

    private void submit(Task task) {
        submit(task, request(task.id().value()));
    }

    private void submit(Task task, Request request) {
        queue.submit(task, request).toCompletableFuture().join();
    }

    private static Request request(String id) {
        return Request.of(new RequestId(new ClientId("client"), new ConsumerId("0"), new ClientTaskId(id)));
    }

    private static Map<String, String> withoutAttemptId(Map<String, String> meta) {
        final Map<String, String> copy = new HashMap<>(meta);
        copy.remove(TaskQueue.ATTEMPT_ID);
        return copy;
    }

    private static Task task(String id, String payload) {
        return new Task(new TaskId(id), Blob.of(payload.getBytes(StandardCharsets.UTF_8)), Map.of());
    }

    /**
     * A clock that stands still and is moved by the test.
     */
    private static final class MovingClock extends Clock {
        private final AtomicLong millis;

        private MovingClock(long millis) {
            this.millis = new AtomicLong(millis);
        }

        void move(long delta) {
            millis.addAndGet(delta);
        }

        @Override
        public long millis() {
            return millis.get();
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis());
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }
}
