package io.github.deripas.taskgrid.queue.memory;

import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.ReadyCallback;
import io.github.deripas.taskgrid.queue.ResultCallback;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.queue.partition.Partition;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent;
import io.github.deripas.taskgrid.queue.partition.Read;
import io.github.deripas.taskgrid.queue.partition.Release;
import io.github.deripas.taskgrid.queue.partition.Step;
import io.github.deripas.taskgrid.queue.partition.Submission;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.task.TaskResult;
import lombok.extern.slf4j.Slf4j;

import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Task queue of a single node, in memory: a {@link Partition} per partition key, its tasks in a {@link MemoryTaskStore},
 * all of them under one lock; events are applied at once. A task without a partition key gets a partition of its own,
 * without pauses. Pauses and deadlines of attempts end on a timer of its own thread. Queued tasks are lost when the
 * process stops; a final result is delivered once, after the task left the queue.
 */
@Slf4j
public final class MemoryTaskQueue implements TaskQueue, AutoCloseable {
    /**
     * Tasks of a lane a partition reads ahead.
     */
    private static final int PREFETCH = 32;

    private final Object lock = new Object();
    private final QueueSettings settings;
    private final DelayPolicy delay;
    private final MemoryTaskStore store = new MemoryTaskStore();
    private final Clock clock = Clock.systemUTC();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(
        Thread.ofPlatform().name("memory-task-queue").daemon().factory());
    /**
     * By partition key; a task without one - under a random key of its own.
     */
    private final Map<PartitionKey, Entry> partitions = new HashMap<>();
    /**
     * Key of the partition of each task in the queue.
     */
    private final Map<TaskId, PartitionKey> keyById = new HashMap<>();
    private final List<ReadyCallback> ready = new CopyOnWriteArrayList<>();
    private final List<ResultCallback> callbacks = new CopyOnWriteArrayList<>();

    public MemoryTaskQueue(QueueSettings settings, DelayPolicy delay) {
        this.settings = settings;
        this.delay = delay;
    }

    @Override
    public CompletionStage<Void> submit(Task task, Request request) {
        final Effects effects = new Effects();
        synchronized (lock) {
            final PartitionKey partitionKey = PartitionKey.of(task.meta());
            final PartitionKey key = keyById.getOrDefault(task.id(), partitionKey != null
                ? partitionKey
                : new PartitionKey(UUID.randomUUID().toString()));
            final Entry entry = partitions.computeIfAbsent(key, k -> new Entry(k, new Partition(partitionKey, settings, delay, PREFETCH)));
            final Submission submission;
            try {
                submission = entry.partition.submit(task, request, join(store.requests(key, task.id())), now());
            } catch (IllegalArgumentException e) {
                dropIfIdle(entry);
                return CompletableFuture.failedFuture(e);
            }
            join(store.removeRequests(key, task.id(), submission.stale()));
            if (submission.put() != null) {
                join(store.put(key, submission.put().slot(), submission.put().task()));
            }
            submission.events().forEach(entry.partition::apply);
            if (submission.put() != null) {
                entry.partition.added(submission.put());
            }
            join(store.putRequests(key, task.id(), submission.requests()));
            if (submission.moved() != null) {
                join(store.remove(key, submission.moved()));
            }
            keyById.put(task.id(), key);
            effects.started(entry.partition, submission.events());
            settle(entry, effects);
        }
        effects.carryOut();
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> complete(AttemptResult result) {
        final Effects effects = new Effects();
        synchronized (lock) {
            final PartitionKey key = keyById.get(result.taskId());
            final Entry entry = key == null
                ? null
                : partitions.get(key);
            if (entry == null) {
                log.debug("Ignoring result of an unknown task: task={} attempt={}", result.taskId(), result.attempt());
                return CompletableFuture.completedFuture(null);
            }
            run(entry, entry.partition.completed(result, now()), effects);
            settle(entry, effects);
        }
        effects.carryOut();
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Receivers are called on the thread that submitted a task, completed an attempt, or of the timer; not under
     * the lock of the queue.
     */
    @Override
    public void onReady(ReadyCallback callback) {
        ready.add(callback);
    }

    /**
     * Each result is delivered once; a failed stage is logged, not repeated: the queue keeps nothing.
     */
    @Override
    public void onResult(ResultCallback callback) {
        callbacks.add(callback);
    }

    /**
     * Stops the timer: pauses and deadlines of attempts no longer end.
     */
    @Override
    public void close() {
        timer.shutdownNow();
    }

    private void tick(Entry entry) {
        final Effects effects = new Effects();
        synchronized (lock) {
            if (partitions.get(entry.key) != entry) {
                return;
            }
            run(entry, entry.partition.tick(now()), effects);
            settle(entry, effects);
        }
        effects.carryOut();
    }

    /**
     * Applies the events, then collects their effects: the state is complete before anyone hears of it, so a receiver
     * may call the queue again at once. Nothing to persist: the final result is delivered after the events, once.
     * Under the lock.
     */
    private void run(
        Entry entry,
        Step step,
        Effects effects
    ) {
        final Step.Finished finished = step.finished();
        final List<StoredRequest> delivered = finished == null
            ? List.of()
            : join(store.requests(entry.key, finished.result().taskId())).stream()
                .filter(request -> request.slot().equals(finished.slot()))
                .toList();
        step.events().forEach(entry.partition::apply);
        if (finished != null) {
            final TaskId taskId = finished.result().taskId();
            join(store.removeRequests(entry.key, taskId, delivered.stream().map(r -> r.request().id()).toList()));
            keyById.remove(taskId);
            effects.finished.add(new Delivery(finished.result(), delivered.stream().map(StoredRequest::request).toList()));
        }
        effects.started(entry.partition, step.events());
    }

    /**
     * After a command: reads what the partition needs (and decides again), releases the done slots, sets the timer.
     * Under the lock.
     */
    private void settle(Entry entry, Effects effects) {
        for (Read read = entry.partition.need(); read != null; read = entry.partition.need()) {
            entry.partition.loaded(read, join(store.read(entry.key, read.lane(), read.from(), read.to(), read.limit())));
            run(entry, entry.partition.tick(now()), effects);
        }
        for (Release release : entry.partition.release()) {
            join(store.release(entry.key, release.lane(), release.from(), release.to()));
        }
        schedule(entry);
        dropIfIdle(entry);
    }

    /**
     * Under the lock.
     */
    private void schedule(Entry entry) {
        final long deadline = entry.partition.nextDeadline();
        if (entry.timer != null && entry.timerAt == deadline) {
            return;
        }
        if (entry.timer != null) {
            entry.timer.cancel(false);
            entry.timer = null;
        }
        final long wait = deadline - now();
        if (wait <= 0) {
            return;
        }
        try {
            entry.timer = timer.schedule(() -> tick(entry), wait, TimeUnit.MILLISECONDS);
            entry.timerAt = deadline;
        } catch (RejectedExecutionException e) {
            log.debug("Queue is closed, partition {} is not woken up", entry.key);
        }
    }

    /**
     * Under the lock.
     */
    private void dropIfIdle(Entry entry) {
        if (entry.partition.isIdle(now())) {
            partitions.remove(entry.key, entry);
            if (entry.timer != null) {
                entry.timer.cancel(false);
            }
        }
    }

    private long now() {
        return clock.millis();
    }

    /**
     * What to tell the receivers after the lock is released.
     */
    private final class Effects {
        private final List<Attempt> started = new ArrayList<>(1);
        private final List<Delivery> finished = new ArrayList<>(1);

        /**
         * Under the lock, after the events are applied.
         */
        void started(Partition partition, List<PartitionEvent> events) {
            for (PartitionEvent event : events) {
                if (event instanceof PartitionEvent.Started start) {
                    started.add(partition.attempt(start));
                }
            }
        }

        void carryOut() {
            for (Delivery delivery : finished) {
                for (ResultCallback callback : callbacks) {
                    deliver(callback, delivery);
                }
            }
            for (Attempt attempt : started) {
                for (ReadyCallback callback : ready) {
                    try {
                        callback.ready(attempt);
                    } catch (RuntimeException e) {
                        log.error("Ready callback failed: task={} attempt={}", attempt.task().id(), attempt.number(), e);
                    }
                }
            }
        }
    }

    private static void deliver(ResultCallback callback, Delivery delivery) {
        final TaskId taskId = delivery.result().taskId();
        final CompletionStage<Void> delivered;
        try {
            delivered = callback.finished(delivery.result(), delivery.requests());
        } catch (RuntimeException e) {
            log.error("Result callback failed: task={}", taskId, e);
            return;
        }
        delivered.whenComplete((ignored, error) -> {
            if (error != null) {
                log.error("Result callback failed: task={}", taskId, error);
            }
        });
    }

    private static <T> T join(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }

    /**
     * A final result and the requests it goes to.
     */
    private record Delivery(
        TaskResult result,
        List<Request> requests
    ) {
    }

    /**
     * A partition and its timer.
     */
    private static final class Entry {
        private final PartitionKey key;
        private final Partition partition;
        private ScheduledFuture<?> timer;
        private long timerAt;

        Entry(PartitionKey key, Partition partition) {
            this.key = key;
            this.partition = partition;
        }
    }
}
