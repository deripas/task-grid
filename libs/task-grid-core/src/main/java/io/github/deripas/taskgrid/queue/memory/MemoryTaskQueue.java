package io.github.deripas.taskgrid.queue.memory;

import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.ReadyCallback;
import io.github.deripas.taskgrid.queue.Receivers;
import io.github.deripas.taskgrid.queue.ResultCallback;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.queue.partition.Partition;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent;
import io.github.deripas.taskgrid.queue.partition.PartitionStore;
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
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Task queue of a single node, in memory: a {@link Partition} per partition id, its tasks in a {@link MemoryTaskStore},
 * all of them under one lock; events are applied at once. Partitions are those of the cluster engine
 * ({@link Partition#idOf}): a task without a partition key gets a partition of its own, without pauses, by its id; the
 * same payload under different partition keys is two tasks. Pauses and deadlines of attempts end on a timer of its own
 * thread. Queued tasks are lost when the process stops; a final result is delivered once, after the task left the
 * queue.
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
    private final Clock clock;
    private final MemoryTaskStore store = new MemoryTaskStore();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(
        Thread.ofPlatform().name("memory-task-queue").daemon().factory());
    private final Map<PartitionKey, Entry> partitions = new HashMap<>();
    private final Receivers receivers = new Receivers();
    /**
     * Effects of the calls nested in a receiver on this thread: carried out by the outermost call, one after another -
     * a receiver that completes an attempt at once (a rejected attempt, no pause) does not recurse per waiting task.
     */
    private final ThreadLocal<ArrayDeque<Effects>> nested = new ThreadLocal<>();

    public MemoryTaskQueue(QueueSettings settings, DelayPolicy delay) {
        this(settings, delay, Clock.systemUTC());
    }

    /**
     * @param clock of the pauses and deadlines; the timer itself runs on the time of the JVM
     */
    MemoryTaskQueue(
        QueueSettings settings,
        DelayPolicy delay,
        Clock clock
    ) {
        this.settings = settings;
        this.delay = delay;
        this.clock = clock;
    }

    @Override
    public CompletionStage<Void> submit(Task task, Request request) {
        final Effects effects = new Effects();
        synchronized (lock) {
            final Entry entry = partitions.computeIfAbsent(Partition.idOf(task.id(), task.meta()), this::entry);
            final Submission submission;
            try {
                submission = entry.partition.submit(task, request, join(entry.store.requests(task.id())), now());
            } catch (IllegalArgumentException e) {
                dropIfIdle(entry);
                return CompletableFuture.failedFuture(e);
            }
            join(entry.store.prepare(task.id(), submission));
            submission.events().forEach(entry.partition::apply);
            if (submission.put() != null) {
                entry.partition.added(submission.put());
            }
            join(entry.store.commit(task.id(), submission));
            effects.started(entry.partition, submission.events());
            settle(entry, effects);
        }
        carryOut(effects);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> complete(AttemptResult result) {
        final Effects effects = new Effects();
        synchronized (lock) {
            final Entry entry = partitions.get(Partition.idOf(result.taskId(), result.meta()));
            if (entry == null) {
                log.debug("Ignoring result of an unknown task: task={} attempt={}", result.taskId(), result.attempt());
                return CompletableFuture.completedFuture(null);
            }
            run(entry, entry.partition.completed(result, now()), effects);
            settle(entry, effects);
        }
        carryOut(effects);
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Receivers are called on the thread that submitted a task, completed an attempt, or of the timer; not under
     * the lock of the queue.
     */
    @Override
    public void onReady(ReadyCallback callback) {
        receivers.onReady(callback);
    }

    /**
     * Each result is delivered once; a failed stage is logged, not repeated: the queue keeps nothing.
     */
    @Override
    public void onResult(ResultCallback callback) {
        receivers.onResult(callback);
    }

    /**
     * Stops the timer: pauses and deadlines of attempts no longer end.
     */
    @Override
    public void close() {
        timer.shutdownNow();
    }

    private Entry entry(PartitionKey id) {
        return new Entry(id, new Partition(Partition.keyOf(id), settings, delay, PREFETCH), new PartitionStore(store, id));
    }

    /**
     * @param at the deadline the timer was set for
     */
    private void tick(Entry entry, long at) {
        final Effects effects = new Effects();
        synchronized (lock) {
            if (partitions.get(entry.id) != entry) {
                return;
            }
            if (entry.timerAt == at) {
                // this timer is running: not done yet, but gone - schedule sets a new one, also for the same deadline
                entry.timer = null;
            }
            run(entry, entry.partition.tick(now()), effects);
            settle(entry, effects);
        }
        carryOut(effects);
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
        final List<StoredRequest> recipients = finished == null
            ? List.of()
            : join(entry.store.recipients(finished));
        step.events().forEach(entry.partition::apply);
        if (finished != null) {
            join(entry.store.delivered(finished.result().taskId(), recipients));
            effects.finished.add(new Delivery(finished.result(), recipients.stream().map(StoredRequest::request).toList()));
        }
        effects.started(entry.partition, step.events());
    }

    /**
     * After a command: reads what the partition needs (and decides again), releases the done slots, sets the timer.
     * Under the lock.
     */
    private void settle(Entry entry, Effects effects) {
        for (Read read = entry.partition.need(); read != null; read = entry.partition.need()) {
            entry.partition.loaded(read, join(entry.store.read(read)));
            run(entry, entry.partition.tick(now()), effects);
        }
        for (Release release : entry.partition.release()) {
            join(entry.store.release(release));
            entry.partition.released(release);
        }
        schedule(entry);
        dropIfIdle(entry);
    }

    /**
     * The timer at the next deadline. A timer that fired early (the clock of the queue and the time of the timer
     * differ) is set again even for the same deadline: a fired timer is forgotten by its tick. Under the lock.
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
            entry.timer = timer.schedule(() -> tick(entry, deadline), wait, TimeUnit.MILLISECONDS);
            entry.timerAt = deadline;
        } catch (RejectedExecutionException e) {
            log.debug("Queue is closed, partition {} is not woken up", entry.id);
        }
    }

    /**
     * Drops an idle partition with what is left of it in the store. Under the lock.
     */
    private void dropIfIdle(Entry entry) {
        if (entry.partition.isIdle(now())) {
            for (Release clear : entry.partition.clear()) {
                join(entry.store.clear(clear));
                entry.partition.released(clear);
            }
            partitions.remove(entry.id, entry);
            if (entry.timer != null) {
                entry.timer.cancel(false);
            }
        }
    }

    /**
     * Carries out the effects, not under the lock; nested in a receiver - queued for the outermost call on this
     * thread.
     */
    private void carryOut(Effects effects) {
        final ArrayDeque<Effects> queued = nested.get();
        if (queued != null) {
            queued.add(effects);
            return;
        }
        final ArrayDeque<Effects> pending = new ArrayDeque<>();
        nested.set(pending);
        try {
            for (Effects next = effects; next != null; next = pending.poll()) {
                next.carryOut();
            }
        } finally {
            nested.remove();
        }
    }

    private long now() {
        return clock.millis();
    }

    private static <T> T join(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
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
                final TaskId taskId = delivery.result().taskId();
                receivers.deliver(delivery.result(), delivery.requests()).whenComplete((ignored, error) -> {
                    if (error != null) {
                        log.error("Result callback failed: task={}", taskId, error);
                    }
                });
            }
            started.forEach(receivers::ready);
        }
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
     * A partition, its store and its timer.
     */
    @RequiredArgsConstructor
    private static final class Entry {
        private final PartitionKey id;
        private final Partition partition;
        private final PartitionStore store;
        private ScheduledFuture<?> timer;
        private long timerAt;
    }
}
