package io.github.deripas.taskgrid.queue.partition;

import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent.Ended;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent.Queued;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent.Started;
import io.github.deripas.taskgrid.queue.partition.PartitionSnapshot.Current;
import io.github.deripas.taskgrid.queue.partition.PartitionSnapshot.Lane;
import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.queue.store.StoredTask;
import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.AttemptStatus;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.task.TaskResult;
import io.github.deripas.taskgrid.task.TaskStatus;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Partition of a queue: the tasks of one partition key, in order, one attempt in progress at a time, retries by
 * attempt status, a pause after each result ({@link DelayPolicy}) before the next attempt - a retry or the next task,
 * a deadline of the attempt in progress ({@link QueueSettings#attemptTimeout}). A task is done once for all the
 * requests that ask for it while it is here.
 * <p>
 * Two lanes by {@link TaskQueue#PRIORITY}: the next task is the head of lane 0 ({@link TaskQueue#FIRST}), when it is
 * empty - of lane 1. A task is in a {@link Slot} of its lane, numbered in order.
 * <p>
 * Event-sourced state machine, the same for every engine (in-memory, Pekko), with a state of a constant size: the
 * cursors of the lanes, the task in progress, the pause. The tasks and their requests are in a
 * {@link io.github.deripas.taskgrid.queue.store.TaskStore}; the partition holds the head of each lane read ahead
 * ({@link #need} - what to read, {@link #loaded} - what was read; not a part of the state, empty after a recovery).
 * <p>
 * A command ({@link #submit}, {@link #completed}, {@link #tick}) only decides: it returns the events (and what to
 * write, the final result) and does not change the state; {@link #apply} changes it - right away in memory, after
 * the events are persisted in Pekko, and on replay. The engine carries out the effects: delivers a final result of
 * a step before its events, hands out the attempt of an applied {@link Started} ({@link #attempt}), calls
 * {@link #tick} at {@link #nextDeadline} and after {@link #loaded}, releases the done slots ({@link #release}).
 * <p>
 * No threads, no clock, no I/O: time is a parameter (epoch ms). Methods are called one at a time.
 */
@Slf4j
public final class Partition {
    public static final int LANES = 2;

    /**
     * {@code null} - a partition of one independent task: no pauses.
     */
    private final PartitionKey key;
    private final QueueSettings settings;
    private final DelayPolicy delay;
    /**
     * Tasks of a lane read ahead at most.
     */
    private final int prefetch;
    /**
     * Slots {@code [head, tail)} of each lane wait.
     */
    private final long[] head = new long[LANES];
    private final long[] tail = new long[LANES];
    /**
     * The task in progress ({@link #running}) or retrying after the pause; {@code null} - none.
     */
    private TaskId current;
    private Slot slot;
    private int attempt;
    private boolean running;
    private long deadline;
    private long resumeAt;

    // read from the store, not a part of the state
    /**
     * Head of each lane: slots from {@link #head}, in order.
     */
    private final List<ArrayDeque<StoredTask>> buffers = new ArrayList<>(LANES);
    /**
     * Slots of each lane below it are in its buffer or done.
     */
    private final long[] loaded = new long[LANES];
    /**
     * Slots of each lane below it are released.
     */
    private final long[] released = new long[LANES];
    /**
     * Of {@link #current}; {@code null} - not read yet (after a recovery).
     */
    private Task task;
    /**
     * The task of {@link #current} is not in the store: it cannot be handed out again.
     */
    private boolean lost;

    public Partition(
        PartitionKey key,
        QueueSettings settings,
        DelayPolicy delay,
        int prefetch
    ) {
        if (prefetch < 1) {
            throw new IllegalArgumentException("prefetch must be >= 1: " + prefetch);
        }
        this.key = key;
        this.settings = settings;
        this.delay = delay;
        this.prefetch = prefetch;
        for (int lane = 0; lane < LANES; lane++) {
            buffers.add(new ArrayDeque<>());
        }
    }

    /**
     * The partition as it was at the snapshot; nothing read from the store yet.
     */
    public static Partition restore(
        PartitionKey key,
        QueueSettings settings,
        DelayPolicy delay,
        int prefetch,
        PartitionSnapshot snapshot
    ) {
        if (snapshot.lanes().size() != LANES) {
            throw new IllegalArgumentException("snapshot of " + snapshot.lanes().size() + " lanes, expected " + LANES);
        }
        final Partition partition = new Partition(key, settings, delay, prefetch);
        for (int lane = 0; lane < LANES; lane++) {
            partition.head[lane] = snapshot.lanes().get(lane).head();
            partition.tail[lane] = snapshot.lanes().get(lane).tail();
            partition.loaded[lane] = partition.head[lane];
        }
        final Current current = snapshot.current();
        if (current != null) {
            partition.current = current.taskId();
            partition.slot = current.slot();
            partition.attempt = current.attempt();
            partition.running = current.running();
            partition.deadline = current.deadline();
        }
        partition.resumeAt = snapshot.resumeAt();
        for (int lane = 0; lane < LANES; lane++) {
            partition.released[lane] = partition.floor(lane);
        }
        return partition;
    }

    /**
     * The lane of a task by its {@link TaskQueue#PRIORITY}.
     *
     * @throws IllegalArgumentException an unknown priority
     */
    public static int lane(Task task) {
        final String priority = task.meta().get(TaskQueue.PRIORITY);
        if (priority == null || priority.equals(TaskQueue.NORMAL)) {
            return 1;
        }
        if (priority.equals(TaskQueue.FIRST)) {
            return 0;
        }
        throw new IllegalArgumentException("unknown priority of task " + task.id() + ": " + priority);
    }

    /**
     * A request of a task. A task already here is not queued again: the request joins it; a request of
     * {@link TaskQueue#FIRST} moves a task waiting in the lane of {@link TaskQueue#NORMAL} to the end of the first lane.
     * The same request again changes nothing.
     *
     * @param written the requests of the task in the store ({@code TaskStore.requests}), stale ones too
     * @throws IllegalArgumentException the id of the task is here with another payload (by hash), an unknown priority
     */
    public Submission submit(
        Task task,
        Request request,
        List<StoredRequest> written,
        long now
    ) {
        final int lane = lane(task);
        final List<StoredRequest> live = new ArrayList<>(written.size());
        final List<RequestId> stale = new ArrayList<>();
        for (StoredRequest waiting : written) {
            if (isLive(waiting.slot())) {
                live.add(waiting);
            } else {
                stale.add(waiting.request().id());
            }
        }
        final String hash = task.payload().hash();
        if (live.isEmpty()) {
            final Slot at = new Slot(lane, tail[lane]);
            final StoredTask put = new StoredTask(at, task);
            return new Submission(queue(task.id(), put, null, now), put, null, List.of(new StoredRequest(request, at, hash)), stale);
        }
        if (!live.getFirst().payloadHash().equals(hash)) {
            throw new IllegalArgumentException("task id is taken by another payload: " + task.id());
        }
        final Slot at = live.stream()
            .map(StoredRequest::slot)
            .filter(s -> s.equals(slot))
            .findFirst()
            .orElseGet(() -> live.stream().map(StoredRequest::slot).min(Comparator.comparingInt(Slot::lane)).orElseThrow());
        if (at.equals(slot) || at.lane() <= lane) {
            final boolean known = live.stream().anyMatch(w -> w.request().id().equals(request.id()) && w.slot().equals(at));
            if (known) {
                return stale.isEmpty()
                    ? Submission.NONE
                    : new Submission(List.of(), null, null, List.of(), stale);
            }
            return new Submission(List.of(), null, null, List.of(new StoredRequest(request, at, hash)), stale);
        }
        final Slot to = new Slot(lane, tail[lane]);
        final StoredTask put = new StoredTask(to, task);
        final Map<RequestId, StoredRequest> moved = new LinkedHashMap<>();
        live.forEach(w -> moved.put(w.request().id(), new StoredRequest(w.request(), to, hash)));
        moved.put(request.id(), new StoredRequest(request, to, hash));
        return new Submission(queue(task.id(), put, at, now), put, at, List.copyOf(moved.values()), stale);
    }

    /**
     * Result of the attempt in progress; a result of an attempt that is not in progress (late, duplicate, timed out)
     * decides nothing.
     */
    public Step completed(AttemptResult result, long now) {
        if (!running || !current.equals(result.taskId()) || attempt != result.attempt()) {
            log.debug("Ignoring result of an attempt not in progress: task={} attempt={}", result.taskId(), result.attempt());
            return Step.NONE;
        }
        return end(result, now);
    }

    /**
     * Time passed: the attempt in progress is over its deadline (RETRY), or the pause is over (the next attempt).
     * After {@link #loaded}: the next task may be known now.
     */
    public Step tick(long now) {
        if (running) {
            return now >= deadline
                ? end(timedOut(), now)
                : Step.NONE;
        }
        if (now < resumeAt) {
            return Step.NONE;
        }
        if (current != null) {
            if (task == null) {
                return Step.NONE;
            }
            return lost
                ? finishLost(now)
                : new Step(List.of(start(current, slot, attempt, now)), null);
        }
        final StoredTask next = next(null, null);
        return next == null
            ? Step.NONE
            : new Step(List.of(start(next.task().id(), next.slot(), 1, now)), null);
    }

    public void apply(PartitionEvent event) {
        switch (event) {
            case Queued queued -> {
                final int lane = queued.slot().lane();
                tail[lane] = Math.max(tail[lane], queued.slot().seq() + 1);
                if (queued.from() != null) {
                    buffers.get(queued.from().lane()).removeIf(q -> q.slot().equals(queued.from()));
                }
            }
            case Started started -> {
                final Slot at = started.slot();
                if (started.attempt() == 1) {
                    final int lane = at.lane();
                    head[lane] = Math.max(head[lane], at.seq() + 1);
                    task = null;
                    final ArrayDeque<StoredTask> buffer = buffers.get(lane);
                    while (!buffer.isEmpty() && buffer.peekFirst().slot().seq() <= at.seq()) {
                        final StoredTask first = buffer.pollFirst();
                        if (first.slot().equals(at)) {
                            task = first.task();
                        }
                    }
                    loaded[lane] = Math.max(loaded[lane], head[lane]);
                    lost = false;
                }
                current = started.taskId();
                slot = at;
                attempt = started.attempt();
                running = true;
                deadline = started.deadline();
            }
            case Ended ended -> {
                running = false;
                deadline = 0;
                resumeAt = ended.resumeAt();
                if (ended.finished()) {
                    current = null;
                    slot = null;
                    task = null;
                    lost = false;
                    attempt = 0;
                } else {
                    attempt = ended.attempt() + 1;
                }
            }
        }
    }

    /**
     * After the events of a {@link Submission} are applied: its task, written into the store, joins the head read
     * ahead or becomes the task in progress.
     */
    public void added(StoredTask put) {
        final Slot at = put.slot();
        if (at.equals(slot) && task == null) {
            task = put.task();
            return;
        }
        final int lane = at.lane();
        if (loaded[lane] == at.seq() && at.seq() < tail[lane] && buffers.get(lane).size() < prefetch) {
            buffers.get(lane).addLast(put);
            loaded[lane] = at.seq() + 1;
        }
    }

    /**
     * What to read from the store next: the task in progress after a recovery, the head of the first lane whose next
     * task is not known yet; {@code null} - nothing.
     */
    public Read need() {
        if (current != null && task == null) {
            return new Read(slot.lane(), slot.seq(), slot.seq() + 1, 1, true);
        }
        for (int lane = 0; lane < LANES; lane++) {
            if (!buffers.get(lane).isEmpty()) {
                return null;
            }
            if (loaded[lane] < tail[lane]) {
                return new Read(lane, loaded[lane], tail[lane], prefetch, false);
            }
        }
        return null;
    }

    /**
     * What the store gave for the {@link Read}; a read that is out of date by now is ignored. Then {@link #tick}.
     */
    public void loaded(Read read, List<StoredTask> tasks) {
        if (read.current()) {
            if (current == null || task != null || !slot.equals(new Slot(read.lane(), read.from()))) {
                return;
            }
            task = tasks.stream()
                .filter(q -> q.slot().equals(slot) && q.task().id().equals(current))
                .map(StoredTask::task)
                .findFirst()
                .orElse(null);
            if (task == null) {
                log.error("Task in progress is not in the store, it fails: key={} task={} slot={}", key, current, slot);
                task = new Task(current, Blob.of(new byte[0]), Map.of());
                lost = true;
            }
            return;
        }
        final int lane = read.lane();
        if (loaded[lane] != read.from()) {
            return;
        }
        final ArrayDeque<StoredTask> buffer = buffers.get(lane);
        for (StoredTask queued : tasks) {
            if (queued.slot().lane() == lane && queued.slot().seq() >= loaded[lane] && queued.slot().seq() < tail[lane]) {
                buffer.addLast(queued);
                loaded[lane] = queued.slot().seq() + 1;
            }
        }
        if (tasks.size() < read.limit()) {
            loaded[lane] = Math.max(loaded[lane], Math.min(read.to(), tail[lane]));
        }
    }

    /**
     * The slots done since the last call, to release in the store: below the head of each lane and the task in
     * progress.
     */
    public List<Release> release() {
        final List<Release> releases = new ArrayList<>(0);
        for (int lane = 0; lane < LANES; lane++) {
            final long floor = floor(lane);
            if (floor > released[lane]) {
                releases.add(new Release(lane, released[lane], floor));
                released[lane] = floor;
            }
        }
        return releases;
    }

    /**
     * The attempt a {@link Started} hands out, after it is applied (and {@link #added}).
     */
    public Attempt attempt(Started started) {
        return new Attempt(task, started.attempt());
    }

    /**
     * When {@link #tick} has something to do (epoch ms): the deadline of the attempt in progress, or the end of the
     * pause; at or before {@code now} - nothing to wait for.
     */
    public long nextDeadline() {
        return running
            ? deadline
            : resumeAt;
    }

    public PartitionSnapshot snapshot() {
        final List<Lane> lanes = new ArrayList<>(LANES);
        for (int lane = 0; lane < LANES; lane++) {
            lanes.add(new Lane(head[lane], tail[lane]));
        }
        final Current now = current == null
            ? null
            : new Current(current, slot, attempt, running, deadline);
        return new PartitionSnapshot(lanes, now, resumeAt);
    }

    /**
     * Nothing waiting, nothing in progress; the pause may still last. Not known until the waiting slots are read.
     */
    public boolean isEmpty() {
        if (running || current != null) {
            return false;
        }
        for (int lane = 0; lane < LANES; lane++) {
            if (!buffers.get(lane).isEmpty() || loaded[lane] < tail[lane]) {
                return false;
            }
        }
        return true;
    }

    /**
     * Empty and the pause is over: the engine may drop the partition - a task of the key coming later may start at once.
     */
    public boolean isIdle(long now) {
        return isEmpty() && now >= resumeAt;
    }

    /**
     * A slot of the task in progress or waiting; others are done or moved away.
     */
    private boolean isLive(Slot at) {
        return at.equals(slot) || at.lane() < LANES && at.seq() >= head[at.lane()] && at.seq() < tail[at.lane()];
    }

    /**
     * Slots of the lane below it are done.
     */
    private long floor(int lane) {
        return slot != null && slot.lane() == lane
            ? Math.min(head[lane], slot.seq())
            : head[lane];
    }

    /**
     * The task goes into its slot; it starts at once if the partition is free and the task is next.
     */
    private List<PartitionEvent> queue(
        TaskId taskId,
        StoredTask put,
        Slot from,
        long now
    ) {
        final List<PartitionEvent> events = new ArrayList<>(2);
        events.add(new Queued(taskId, put.slot(), from));
        if (!running && current == null && now >= resumeAt) {
            final StoredTask next = next(put, from);
            if (next != null) {
                events.add(start(next.task().id(), next.slot(), 1, now));
            }
        }
        return events;
    }

    /**
     * The next task to start: the head of the first lane that is not empty; {@code null} - none, or not known until
     * a lane is read.
     *
     * @param added   a task about to be written at the end of its lane, {@code null} - none
     * @param removed a slot about to be left, {@code null} - none
     */
    private StoredTask next(StoredTask added, Slot removed) {
        for (int lane = 0; lane < LANES; lane++) {
            for (StoredTask queued : buffers.get(lane)) {
                if (!queued.slot().equals(removed)) {
                    return queued;
                }
            }
            if (loaded[lane] < tail[lane]) {
                return null;
            }
            if (added != null && added.slot().lane() == lane) {
                return added;
            }
        }
        return null;
    }

    private Started start(
        TaskId taskId,
        Slot at,
        int number,
        long now
    ) {
        return new Started(taskId, at, number, now + settings.attemptTimeout().toMillis());
    }

    /**
     * The attempt in progress ended with the result: the task finishes or retries, the pause starts; without a pause
     * the next attempt goes out at once.
     */
    private Step end(AttemptResult result, long now) {
        final Duration pause = key == null
            ? Duration.ZERO
            : delay.after(key, result);
        final long resume = pause.isPositive()
            ? now + pause.toMillis()
            : now;
        final TaskResult finished = switch (result.status()) {
            case DONE -> finish(TaskStatus.DONE, result.body(), null, result.meta());
            case FAILED -> finish(TaskStatus.FAILED, null, result.error(), result.meta());
            case RETRY -> attempt >= settings.maxAttempts() || lost
                ? finish(TaskStatus.FAILED, null, "attempts exhausted, last error: " + result.error(), result.meta())
                : null;
        };
        final List<PartitionEvent> events = new ArrayList<>(2);
        events.add(new Ended(current, attempt, finished != null, resume));
        if (resume <= now) {
            if (finished == null) {
                events.add(start(current, slot, attempt + 1, now));
            } else {
                final StoredTask next = next(null, null);
                if (next != null) {
                    events.add(start(next.task().id(), next.slot(), 1, now));
                }
            }
        }
        return new Step(events, finished == null ? null : new Step.Finished(finished, slot));
    }

    /**
     * The task waiting for its next attempt is not in the store: it fails.
     */
    private Step finishLost(long now) {
        final TaskResult failed = finish(TaskStatus.FAILED, null, "task is lost from the store", Map.of());
        return new Step(List.of(new Ended(current, attempt, true, now)), new Step.Finished(failed, slot));
    }

    private TaskResult finish(
        TaskStatus status,
        Blob body,
        String error,
        Map<String, String> meta
    ) {
        final Map<String, String> copy = new HashMap<>(meta);
        copy.put(TaskQueue.ATTEMPTS, String.valueOf(attempt));
        return new TaskResult(current, status, body, error, copy);
    }

    private AttemptResult timedOut() {
        return new AttemptResult(current, attempt, task == null ? Map.of() : task.meta(), AttemptStatus.RETRY, null,
            "no result within " + settings.attemptTimeout());
    }
}
