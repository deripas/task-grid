package io.github.deripas.taskgrid.queue.pekko;

import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.partition.Partition;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent;
import io.github.deripas.taskgrid.queue.partition.PartitionSnapshot;
import io.github.deripas.taskgrid.queue.partition.Read;
import io.github.deripas.taskgrid.queue.partition.Release;
import io.github.deripas.taskgrid.queue.partition.Step;
import io.github.deripas.taskgrid.queue.partition.Submission;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.queue.store.StoredTask;
import io.github.deripas.taskgrid.queue.store.TaskStore;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.Done;
import org.apache.pekko.actor.CoordinatedShutdown;
import org.apache.pekko.actor.NoSerializationVerificationNeeded;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.TimerScheduler;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityTypeKey;
import org.apache.pekko.pattern.StatusReply;
import org.apache.pekko.persistence.typed.PersistenceId;
import org.apache.pekko.persistence.typed.RecoveryCompleted;
import org.apache.pekko.persistence.typed.SnapshotAdapter;
import org.apache.pekko.persistence.typed.javadsl.CommandHandler;
import org.apache.pekko.persistence.typed.javadsl.Effect;
import org.apache.pekko.persistence.typed.javadsl.EffectBuilder;
import org.apache.pekko.persistence.typed.javadsl.EventHandler;
import org.apache.pekko.persistence.typed.javadsl.EventSourcedBehavior;
import org.apache.pekko.persistence.typed.javadsl.RetentionCriteria;
import org.apache.pekko.persistence.typed.javadsl.SignalHandler;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * A partition of the queue in the cluster: a sharded event-sourced entity per partition key, running the
 * {@link Partition} state machine. The journal gets light events only (slots, attempts, ends); the tasks and their
 * requests are in the {@link TaskStore}. Events are persisted before anyone hears of them; then the attempts go to the
 * receivers of this node.
 * <ul>
 *   <li>Store I/O (the requests of a submitted task, the head of a lane, the requests of a finished task) runs with
 *   the other commands stashed: a partition does one thing at a time. A submission writes the task into its slot
 *   before its event and the request after it (see {@link Submission}): a request row of a waiting slot is always of
 *   its task, rows left by a failure are stale and ignored.</li>
 *   <li>A final result is not persisted: the entity reads the requests of the task, delivers the result to the
 *   receivers of this node, and persists the end of the task only once all of them succeeded. A delivery that failed
 *   decides again: the result of a worker fails its {@code Complete} (the worker repeats it), the result of a deadline
 *   is decided again by a tick after {@code redeliver-after}. A receiver that is down holds its partitions.</li>
 *   <li>Timers: the deadline of the attempt in progress and the end of the pause ({@link Partition#nextDeadline}).</li>
 *   <li>Recovery: from the last snapshot and the events after it (both of a constant size), then the task in
 *   progress and the heads of the lanes are read from the store; then a tick (deadlines that passed while the entity
 *   was down). An attempt in progress is not handed out again: its result may still come, on any node; otherwise its
 *   deadline retries it.</li>
 *   <li>Passivation: an empty entity (nothing waiting or in progress) stays for {@code idle-timeout}, then
 *   stops itself if still empty and its pause is over. A key whose tasks come seldom but more often than that is not
 *   recovered from the journal for each of them, and its pause is known from memory; once it is gone, the pause is
 *   surely over and the next task may start at once. The value is a matter of cost, not of politeness: the entity
 *   never stops before its pause ends. Before it stops it persists {@link Rested} with a snapshot of the empty state:
 *   the next recovery of the key reads the snapshot only, the journal of a long-lived key does not grow.
 *   A command may reach it after it asked to: if it has work when the stop comes, it sends itself a tick through
 *   sharding before stopping - the shard holds the tick and starts the entity again. A stop it did not ask for
 *   (rebalance, the node leaving) needs no tick: the entity is remembered and starts on its new node.</li>
 * </ul>
 */
@Slf4j
final class PartitionEntity extends EventSourcedBehavior<PartitionEntity.Command, Object, Partition> {
    static final EntityTypeKey<Command> TYPE_KEY = EntityTypeKey.create(Command.class, "task-grid-partition");
    /**
     * Prefix of the error of a submission the partition refuses: the queue fails it with
     * {@link IllegalArgumentException}; other errors are of the store.
     */
    static final String REFUSED = "refused: ";

    /**
     * Messages of the entity, also between nodes: serialized with Jackson (reference.conf).
     */
    sealed interface Command {
    }

    /**
     * Replies {@link StatusReply#ack()} once the request is persisted (or was there already); an error starting with
     * {@link #REFUSED} if the id of the task is taken by another payload or its priority is unknown, another error if
     * the store failed.
     */
    record Submit(
        Task task,
        Request request,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Command {
    }

    /**
     * Replies once the result is taken: a final one - delivered and its end persisted, an error if the delivery
     * failed; at once if the attempt is not in progress (it is ignored).
     */
    record Complete(
        AttemptResult result,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Command {
    }

    record Tick() implements Command {
    }

    /**
     * The entity has been empty for {@code idle-timeout}.
     */
    record Idle() implements Command {
    }

    /**
     * Event of the entity, not of the partition: it is empty and its pause is over, about to passivate. Triggers the
     * snapshot of the empty state (events before it are deleted by the retention).
     */
    record Rested() {
    }

    /**
     * Stop message of sharding: passivation and rebalance.
     */
    record Stop() implements Command {
    }

    /**
     * What the entities of this node share.
     *
     * @param store           the tasks and requests of the partitions
     * @param prefetch        tasks of a lane read ahead
     * @param redeliverAfter  pause before deciding a result of a deadline again after a failed delivery, before
     *                        reading the store again after it failed
     * @param deliveryTimeout a delivery of a final result not done this long has failed
     * @param snapshotEvery   events between snapshots
     * @param idleTimeout     an empty entity stays this long before it passivates
     */
    record Settings(
        QueueSettings queue,
        DelayPolicy delay,
        TaskStore store,
        int prefetch,
        Duration redeliverAfter,
        Duration deliveryTimeout,
        int snapshotEvery,
        Duration idleTimeout
    ) {
    }

    private static final String TICK = "tick";
    private static final String IDLE = "idle";
    /**
     * A tick after a failed delivery of the result of a deadline or a failed read; apart from {@link #TICK}, which
     * follows the deadline.
     */
    private static final String RETRY = "retry";
    private static final String KEY_PREFIX = "k:";
    private static final String TASK_PREFIX = "t:";

    private final ActorContext<Command> context;
    private final TimerScheduler<Command> timers;
    private final ActorRef<ClusterSharding.ShardCommand> shard;
    private final String entityId;
    private final Settings settings;
    private final Receivers receivers;
    /**
     * Partition key, {@code null} - an independent task.
     */
    private final PartitionKey key;
    /**
     * The partition in the store: the entity id, unique for independent tasks too.
     */
    private final PartitionKey storeKey;
    /**
     * Store I/O in progress: other commands wait in the stash.
     */
    private boolean busy;
    /**
     * Passivation is requested: the next stop is the answer to it.
     */
    private boolean passivating;
    /**
     * Partition events after the last {@link Rested}, also replayed ones: an empty partition needs a new snapshot.
     */
    private boolean changed;

    private PartitionEntity(
        ActorContext<Command> context,
        TimerScheduler<Command> timers,
        String entityId,
        ActorRef<ClusterSharding.ShardCommand> shard,
        Settings settings,
        Receivers receivers
    ) {
        super(PersistenceId.of(TYPE_KEY.name(), entityId));
        this.context = context;
        this.timers = timers;
        this.shard = shard;
        this.entityId = entityId;
        this.settings = settings;
        this.receivers = receivers;
        this.key = keyOf(entityId);
        this.storeKey = new PartitionKey(entityId);
    }

    static Behavior<Command> create(
        String entityId,
        ActorRef<ClusterSharding.ShardCommand> shard,
        Settings settings,
        Receivers receivers
    ) {
        return Behaviors.setup(context -> Behaviors.withTimers(timers ->
            new PartitionEntity(context, timers, entityId, shard, settings, receivers)));
    }

    /**
     * Entity of a task: its partition key, or the task itself when it has none.
     */
    static String entityId(TaskId taskId, Map<String, String> meta) {
        final PartitionKey partitionKey = PartitionKey.of(meta);
        return partitionKey != null
            ? KEY_PREFIX + partitionKey.value()
            : TASK_PREFIX + taskId;
    }

    @Override
    public Partition emptyState() {
        return new Partition(key, settings.queue(), settings.delay(), settings.prefetch());
    }

    @Override
    public CommandHandler<Command, Object, Partition> commandHandler() {
        return newCommandHandlerBuilder()
            .forAnyState()
            .onCommand(Looked.class, this::looked)
            .onCommand(Prepared.class, this::prepared)
            .onCommand(Submitted.class, this::submitted)
            .onCommand(Loaded.class, this::loaded)
            .onCommand(Delivered.class, this::delivered)
            .onCommand(NotDelivered.class, this::notDelivered)
            .onCommand(Stop.class, this::stop)
            .onCommand(c -> busy, (state, c) -> Effect().stash())
            .onCommand(Submit.class, this::submit)
            .onCommand(Complete.class, (state, c) -> run(state, state.completed(c.result(), now()), c.replyTo()))
            .onCommand(Tick.class, this::tick)
            .onCommand(Idle.class, this::idle)
            .build();
    }

    @Override
    public EventHandler<Partition, Object> eventHandler() {
        return (state, event) -> {
            if (event instanceof PartitionEvent change) {
                state.apply(change);
                changed = true;
            } else {
                changed = false;
            }
            return state;
        };
    }

    /**
     * {@link Rested}: the snapshot of the empty partition, so that its next recovery reads only that.
     */
    @Override
    public boolean shouldSnapshot(
        Partition state,
        Object event,
        long sequenceNr
    ) {
        return event instanceof Rested;
    }

    /**
     * The task in progress and the heads of the lanes are read first ({@link #settle}), then a tick.
     */
    @Override
    public SignalHandler<Partition> signalHandler() {
        return newSignalHandlerBuilder()
            .onSignal(RecoveryCompleted.instance(), state -> {
                settle(state);
                if (!busy && !state.isEmpty()) {
                    context.getSelf().tell(new Tick());
                }
            })
            .build();
    }

    @Override
    public RetentionCriteria retentionCriteria() {
        return RetentionCriteria.snapshotEvery(settings.snapshotEvery(), 2).withDeleteEventsOnSnapshot();
    }

    /**
     * The state is mutable: the snapshot store gets an immutable copy, taken on the thread of the entity.
     */
    @Override
    public SnapshotAdapter<Partition> snapshotAdapter() {
        return new SnapshotAdapter<>() {
            @Override
            public Object toJournal(Partition state) {
                return state.snapshot();
            }

            @Override
            public Partition fromJournal(Object from) {
                return Partition.restore(key, settings.queue(), settings.delay(), settings.prefetch(), (PartitionSnapshot) from);
            }
        };
    }

    /**
     * Reads the requests of the task in the store: the partition decides with them ({@link #looked}).
     */
    private Effect<Object, Partition> submit(Partition state, Submit submit) {
        busy = true;
        context.pipeToSelf(store().requests(storeKey, submit.task().id()),
            (written, error) -> new Looked(submit, written, error));
        return Effect().none();
    }

    /**
     * Decided: stale requests removed and the task written into its slot before the events ({@link #prepared}).
     */
    private Effect<Object, Partition> looked(Partition state, Looked looked) {
        final Submit submit = looked.submit();
        if (looked.error() != null) {
            return refuse(state, submit, StatusReply.error("store failed: " + looked.error()));
        }
        final Submission submission;
        try {
            submission = state.submit(submit.task(), submit.request(), looked.written(), now());
        } catch (IllegalArgumentException e) {
            return refuse(state, submit, StatusReply.error(REFUSED + e.getMessage()));
        }
        final TaskId taskId = submit.task().id();
        final CompletionStage<Void> written = removeRequests(taskId, submission.stale())
            .thenCompose(ignored -> submission.put() == null
                ? done()
                : store().put(storeKey, submission.put().slot(), submission.put().task()));
        context.pipeToSelf(written, (ignored, error) -> new Prepared(submit, submission, error));
        return Effect().none();
    }

    /**
     * The task is in its slot: the events are persisted, then the requests written and the slot it left removed
     * ({@link #submitted}).
     */
    private Effect<Object, Partition> prepared(Partition state, Prepared prepared) {
        final Submit submit = prepared.submit();
        if (prepared.error() != null) {
            return refuse(state, submit, StatusReply.error("store failed: " + prepared.error()));
        }
        final Submission submission = prepared.submission();
        final TaskId taskId = submit.task().id();
        return persist(submission.events(), applied -> {
            if (submission.put() != null) {
                applied.added(submission.put());
            }
            handOut(applied, submission.events());
            final CompletionStage<Void> written = submission.requests().isEmpty()
                ? done()
                : store().putRequests(storeKey, taskId, submission.requests());
            context.pipeToSelf(written.thenCompose(ignored -> submission.moved() == null
                    ? done()
                    : store().remove(storeKey, submission.moved())),
                (ignored, error) -> new Submitted(submit, error));
        });
    }

    private Effect<Object, Partition> submitted(Partition state, Submitted submitted) {
        if (submitted.error() != null) {
            log.warn("Request not written, the client repeats it: key={} task={} error={}",
                key, submitted.submit().task().id(), submitted.error());
            submitted.submit().replyTo().tell(StatusReply.error("store failed: " + submitted.error()));
        } else {
            submitted.submit().replyTo().tell(StatusReply.ack());
        }
        return resume(state);
    }

    private Effect<Object, Partition> refuse(
        Partition state,
        Submit submit,
        StatusReply<Done> error
    ) {
        submit.replyTo().tell(error);
        return resume(state);
    }

    /**
     * Store I/O is over: the stashed commands go on.
     */
    private Effect<Object, Partition> resume(Partition state) {
        busy = false;
        settle(state);
        return Effect().unstashAll();
    }

    /**
     * The partition needs the store first ({@link #settle} reads it, a tick follows), or decides.
     */
    private Effect<Object, Partition> tick(Partition state, Tick tick) {
        if (state.need() != null) {
            settle(state);
            return Effect().none();
        }
        return run(state, state.tick(now()), null);
    }

    private Effect<Object, Partition> loaded(Partition state, Loaded loaded) {
        busy = false;
        if (loaded.error() != null) {
            log.warn("Store not read, reading again in {}: key={} error={}", settings.redeliverAfter(), key, loaded.error());
            timers.startSingleTimer(RETRY, new Tick(), settings.redeliverAfter());
            return Effect().unstashAll();
        }
        state.loaded(loaded.read(), loaded.tasks());
        return run(state, state.tick(now()), null).thenUnstashAll();
    }

    /**
     * Empty for the idle timeout: passivate, unless work came or the pause still lasts (then once it ends).
     */
    private Effect<Object, Partition> idle(Partition state, Idle idle) {
        final long now = now();
        if (!state.isEmpty() || passivating) {
            return Effect().none();
        }
        if (!state.isIdle(now)) {
            timers.startSingleTimer(IDLE, new Idle(), Duration.ofMillis(state.nextDeadline() - now));
            return Effect().none();
        }
        passivating = true;
        if (!changed) {
            passivate();
            return Effect().none();
        }
        return Effect().persist(new Rested()).thenRun(rested -> passivate());
    }

    private void passivate() {
        shard.tell(new ClusterSharding.Passivate<>(context.getSelf()));
    }

    /**
     * Passivation or rebalance. Work that came after the request to passivate is not dropped: a tick through sharding
     * starts the entity again (here or on its new node). Store I/O in progress is dropped: a submission not answered
     * is repeated by its client, a result by its worker.
     */
    private Effect<Object, Partition> stop(Partition state, Stop stop) {
        final boolean stopping = CoordinatedShutdown.get(context.getSystem()).getShutdownReason().isPresent();
        if (passivating && !stopping && !state.isIdle(now())) {
            log.debug("Work came while passivating, starting again: key={}", key);
            ClusterSharding.get(context.getSystem()).entityRefFor(TYPE_KEY, entityId).tell(new Tick());
        }
        return Effect().stop();
    }

    /**
     * A step without a final result is persisted at once; with one - the requests of the task are read and the result
     * goes to the receivers first.
     *
     * @param replyTo of the {@link Complete} that decided the step, {@code null} - of a tick
     */
    private EffectBuilder<Object, Partition> run(
        Partition state,
        Step step,
        ActorRef<StatusReply<Done>> replyTo
    ) {
        if (step.finished() == null) {
            final EffectBuilder<Object, Partition> effect = persist(step.events(), applied -> handOut(applied, step.events()));
            return replyTo == null
                ? effect
                : effect.thenRun(s -> replyTo.tell(StatusReply.ack()));
        }
        busy = true;
        timers.cancel(IDLE);
        final Step.Finished finished = step.finished();
        final CompletionStage<List<RequestId>> delivery = store().requests(storeKey, finished.result().taskId())
            .thenCompose(written -> {
                final List<StoredRequest> requests = written.stream()
                    .filter(request -> request.slot().equals(finished.slot()))
                    .toList();
                return receivers.deliver(finished.result(), requests.stream().map(StoredRequest::request).toList())
                    .thenApply(ignored -> requests.stream().map(request -> request.request().id()).toList());
            })
            .toCompletableFuture()
            .orTimeout(settings.deliveryTimeout().toMillis(), TimeUnit.MILLISECONDS);
        context.pipeToSelf(delivery, (requests, error) -> error == null
            ? new Delivered(step, requests, replyTo)
            : new NotDelivered(step, String.valueOf(error), replyTo));
        return Effect().none();
    }

    /**
     * The result reached the receivers: the end of the task is persisted, its requests removed.
     */
    private Effect<Object, Partition> delivered(Partition state, Delivered delivered) {
        final Step step = delivered.step();
        final TaskId taskId = step.finished().result().taskId();
        busy = false;
        final EffectBuilder<Object, Partition> persisted = persist(step.events(), applied -> {
            handOut(applied, step.events());
            removeRequests(taskId, delivered.requests()).whenComplete((ignored, error) -> {
                if (error != null) {
                    log.warn("Requests of a finished task not removed, left stale: key={} task={} error={}", key, taskId, error);
                }
            });
        });
        final EffectBuilder<Object, Partition> effect = delivered.replyTo() == null
            ? persisted
            : persisted.thenRun(s -> delivered.replyTo().tell(StatusReply.ack()));
        return effect.thenUnstashAll();
    }

    private Effect<Object, Partition> notDelivered(Partition state, NotDelivered failed) {
        busy = false;
        final TaskId taskId = failed.step().finished().result().taskId();
        if (failed.replyTo() != null) {
            log.warn("Result not delivered, the worker repeats it: key={} task={} error={}", key, taskId, failed.error());
            failed.replyTo().tell(StatusReply.error("result not delivered: " + failed.error()));
        } else {
            log.warn("Result not delivered, decided again in {}: key={} task={} error={}",
                settings.redeliverAfter(), key, taskId, failed.error());
            timers.startSingleTimer(RETRY, new Tick(), settings.redeliverAfter());
        }
        return Effect().unstashAll();
    }

    /**
     * Persists the events, then carries out their effects and settles; no events - only settles.
     */
    private EffectBuilder<Object, Partition> persist(List<PartitionEvent> events, Consumer<Partition> effects) {
        if (events.isEmpty()) {
            return Effect().none().thenRun(state -> {
                effects.accept(state);
                settle(state);
            });
        }
        return Effect().persist(List.<Object>copyOf(events)).thenRun(state -> {
            effects.accept(state);
            settle(state);
        });
    }

    private void handOut(Partition state, List<PartitionEvent> events) {
        for (PartitionEvent event : events) {
            if (event instanceof PartitionEvent.Started started) {
                receivers.ready(state.attempt(started));
            }
        }
    }

    /**
     * After a command: the done slots released, the timer at the next deadline; the store read if the partition needs
     * it (a tick follows); empty - the idle timer, counted from when it became empty.
     */
    private void settle(Partition state) {
        for (Release release : state.release()) {
            store().release(storeKey, release.lane(), release.from(), release.to()).whenComplete((ignored, error) -> {
                if (error != null) {
                    log.warn("Slots not released, left in the store: key={} release={} error={}", key, release, error);
                }
            });
        }
        final long now = now();
        final long deadline = state.nextDeadline();
        if (deadline > now) {
            timers.startSingleTimer(TICK, new Tick(), Duration.ofMillis(deadline - now));
        } else {
            timers.cancel(TICK);
        }
        if (!busy) {
            final Read read = state.need();
            if (read != null) {
                busy = true;
                context.pipeToSelf(store().read(storeKey, read.lane(), read.from(), read.to(), read.limit()),
                    (tasks, error) -> new Loaded(read, tasks, error));
            }
        }
        if (!state.isEmpty() || busy) {
            timers.cancel(IDLE);
        } else if (!timers.isTimerActive(IDLE)) {
            timers.startSingleTimer(IDLE, new Idle(), settings.idleTimeout());
        }
    }

    private CompletionStage<Void> removeRequests(TaskId taskId, List<RequestId> requests) {
        return requests.isEmpty()
            ? done()
            : store().removeRequests(storeKey, taskId, requests);
    }

    private TaskStore store() {
        return settings.store();
    }

    private static CompletionStage<Void> done() {
        return CompletableFuture.completedFuture(null);
    }

    private static PartitionKey keyOf(String entityId) {
        return entityId.startsWith(KEY_PREFIX)
            ? new PartitionKey(entityId.substring(KEY_PREFIX.length()))
            : null;
    }

    private static long now() {
        return System.currentTimeMillis();
    }

    /**
     * Messages of the entity to itself, results of store I/O and deliveries: never leave the node.
     */
    private sealed interface Internal extends Command, NoSerializationVerificationNeeded {
    }

    /**
     * @param written the requests of the task in the store; {@code null} on an error
     */
    private record Looked(
        Submit submit,
        List<StoredRequest> written,
        Throwable error
    ) implements Internal {
    }

    private record Prepared(
        Submit submit,
        Submission submission,
        Throwable error
    ) implements Internal {
    }

    private record Submitted(
        Submit submit,
        Throwable error
    ) implements Internal {
    }

    private record Loaded(
        Read read,
        List<StoredTask> tasks,
        Throwable error
    ) implements Internal {
    }

    /**
     * The final result of the step reached all the receivers.
     *
     * @param requests the requests it went to, to remove
     */
    private record Delivered(
        Step step,
        List<RequestId> requests,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Internal {
    }

    private record NotDelivered(
        Step step,
        String error,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Internal {
    }
}
