package io.github.deripas.workerstand.load;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.AttemptStatus;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Assignment;
import io.github.deripas.taskgrid.worker.AttemptCallback;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.Worker;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The queue of the stand: partitions (hosts) of each kind, at most one attempt of a partition in progress, as a queue
 * partition does - the next attempt of a partition is made only after the result of the previous one (any status, a
 * RETRY too) or after {@code attemptTimeout}. A check of the worker: two attempts of one partition never run at the
 * same time (the handler logs its calls with the partition).
 * <ul>
 *   <li>At the rate of the kind an idle partition at random gets an attempt; none idle - skipped.</li>
 *   <li>An attempt carries its kind, its partition ({@link #PARTITION}; with affinity also the affinity key), the
 *   origin - this generator - and the time it was made.</li>
 *   <li>A result comes to the node of the session of its runner, whatever node made the attempt: there it goes to the
 *   generator of its origin ({@link ResultRelay}). A result of another attempt than the one of the partition in
 *   progress (it came after a RETRY or a timeout) is late: counted, nothing else.</li>
 * </ul>
 */
@Slf4j
public final class LoadGenerator implements AttemptCallback, AutoCloseable {
    /**
     * Task meta: when the attempt was made, epoch millis.
     */
    public static final String MADE_AT = "made-at";
    /**
     * Task meta: the generator that made the attempt - where its result goes.
     */
    public static final String ORIGIN = "origin";
    /**
     * Task meta: the partition of the attempt; the handler gets it as {@code x-meta-partition}.
     */
    public static final String PARTITION = "partition";

    /**
     * Load of a kind.
     *
     * @param rate       attempts per second; 0 - none
     * @param partitions partitions of the kind on this node
     * @param affinity   the partition is the affinity key as well (hosts of the crawler: warm connections)
     */
    public record KindLoad(
        Kind kind,
        double rate,
        int partitions,
        boolean affinity
    ) {
    }

    /**
     * The end of an attempt for the generator of its origin.
     *
     * @param madeAt epoch millis; 0 - not known
     */
    public record Outcome(
        TaskId taskId,
        Kind kind,
        String partition,
        AttemptStatus status,
        long madeAt
    ) {
    }

    private final Worker worker;
    private final LoadEvents events;
    private final ResultRelay relay;
    private final String node;
    private final String origin;
    private final Duration attemptTimeout;
    private final Clock clock;
    private final List<KindLoad> loads;
    /**
     * Partition -> the attempt in progress there.
     */
    private final Map<String, InProgress> inProgress = new HashMap<>();
    private final AtomicLong sequence = new AtomicLong();
    private ScheduledExecutorService timer;

    /**
     * @param node   name of this node, for the task ids
     * @param origin this generator among the generators of the nodes, for the relay of results
     */
    public LoadGenerator(
        Worker worker,
        LoadEvents events,
        ResultRelay relay,
        String node,
        String origin,
        Duration attemptTimeout,
        List<KindLoad> loads,
        Clock clock
    ) {
        this.worker = worker;
        this.events = events;
        this.relay = relay;
        this.node = node;
        this.origin = origin;
        this.attemptTimeout = attemptTimeout;
        this.clock = clock;
        this.loads = List.copyOf(loads);
    }

    /**
     * Starts making attempts; register the generator as a callback of the worker first.
     */
    public synchronized void start() {
        timer = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("load-generator").daemon().factory());
        for (KindLoad load : loads) {
            if (load.rate() > 0) {
                final long period = Math.max(1, Math.round(TimeUnit.SECONDS.toNanos(1) / load.rate()));
                timer.scheduleAtFixedRate(() -> make(load), period, period, TimeUnit.NANOSECONDS);
            }
            log.info("Load: kind={} rate={}/s partitions={} affinity={}", load.kind(), load.rate(), load.partitions(),
                load.affinity());
        }
        timer.scheduleWithFixedDelay(this::expire, 1, 1, TimeUnit.SECONDS);
    }

    /**
     * Makes an attempt of the kind in an idle partition; none idle - skipped.
     */
    void make(KindLoad load) {
        final String id = node + "-" + sequence.incrementAndGet();
        final String partition = idle(load, new TaskId(id));
        if (partition == null) {
            events.skipped(load.kind());
            return;
        }
        final Map<String, String> meta = new HashMap<>();
        meta.put(Worker.KIND, load.kind().value());
        meta.put(PARTITION, partition);
        meta.put(ORIGIN, origin);
        meta.put(MADE_AT, Long.toString(clock.millis()));
        if (load.affinity()) {
            meta.put(Worker.AFFINITY_KEY, partition);
        }
        final Task task = new Task(new TaskId(id), new Blob.Inline(id.getBytes(StandardCharsets.UTF_8)), meta);
        worker.assign(new Attempt(task, 1)).whenComplete((assignment, error) -> {
            if (error != null || assignment instanceof Assignment.Rejected) {
                free(partition, task.id());
                events.rejected(load.kind(), error != null
                    ? String.valueOf(error)
                    : ((Assignment.Rejected) assignment).reason());
            } else {
                events.accepted(load.kind());
            }
        });
    }

    /**
     * A result that came to this node: to the generator of its origin.
     */
    @Override
    public CompletionStage<Void> complete(AttemptResult result) {
        final Kind kind = Kind.of(result.meta());
        final String partition = result.meta().get(PARTITION);
        final String to = result.meta().get(ORIGIN);
        if (kind == null || partition == null || to == null) {
            return CompletableFuture.completedFuture(null);
        }
        final Outcome outcome = new Outcome(result.taskId(), kind, partition, result.status(), madeAt(result.meta()));
        if (to.equals(origin)) {
            receive(outcome);
        } else {
            relay.send(to, outcome);
        }
        return CompletableFuture.completedFuture(null);
    }

    /**
     * The end of an attempt this generator made: its partition is idle again.
     */
    public void receive(Outcome outcome) {
        if (free(outcome.partition(), outcome.taskId())) {
            events.result(outcome.kind(), outcome.status(), outcome.madeAt() == 0
                ? null
                : Duration.ofMillis(clock.millis() - outcome.madeAt()));
        } else {
            events.late(outcome.kind(), outcome.status());
        }
    }

    @Override
    public synchronized void close() {
        if (timer != null) {
            timer.shutdownNow();
            timer = null;
        }
    }

    /**
     * Partitions with an attempt in progress longer than the attempt timeout are idle again, as a queue retries.
     */
    void expire() {
        final long before = clock.millis() - attemptTimeout.toMillis();
        synchronized (inProgress) {
            inProgress.values().removeIf(attempt -> {
                if (attempt.since() < before) {
                    events.timedOut(attempt.kind());
                    return true;
                }
                return false;
            });
        }
    }

    /**
     * Takes an idle partition of the kind at random (a few tries), {@code null} - none found.
     */
    private String idle(KindLoad load, TaskId taskId) {
        final ThreadLocalRandom random = ThreadLocalRandom.current();
        synchronized (inProgress) {
            for (int i = 0; i < 8; i++) {
                final String partition = load.kind().value() + "/" + node + "/" + random.nextInt(load.partitions());
                if (!inProgress.containsKey(partition)) {
                    inProgress.put(partition, new InProgress(taskId, load.kind(), clock.millis()));
                    return partition;
                }
            }
        }
        return null;
    }

    /**
     * The partition is idle again if {@code taskId} is its attempt in progress.
     */
    private boolean free(String partition, TaskId taskId) {
        synchronized (inProgress) {
            final InProgress current = inProgress.get(partition);
            if (current != null && current.taskId().equals(taskId)) {
                inProgress.remove(partition);
                return true;
            }
            return false;
        }
    }

    private static long madeAt(Map<String, String> meta) {
        try {
            return Long.parseLong(meta.getOrDefault(MADE_AT, "0"));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private record InProgress(
        TaskId taskId,
        Kind kind,
        long since
    ) {
    }
}
