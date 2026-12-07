package io.github.deripas.taskgrid.queue.pekko;

import io.github.deripas.taskgrid.queue.DelayPolicy;
import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.QueueSettings;
import io.github.deripas.taskgrid.queue.Receivers;
import io.github.deripas.taskgrid.queue.partition.Partition;
import io.github.deripas.taskgrid.queue.partition.PartitionEvent;
import io.github.deripas.taskgrid.queue.partition.PartitionSnapshot;
import io.github.deripas.taskgrid.queue.partition.PartitionStore;
import io.github.deripas.taskgrid.queue.partition.Read;
import io.github.deripas.taskgrid.queue.partition.Release;
import io.github.deripas.taskgrid.queue.partition.Step;
import io.github.deripas.taskgrid.queue.partition.Submission;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.queue.store.StoredTask;
import io.github.deripas.taskgrid.queue.store.TaskStore;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.Done;
import org.apache.pekko.actor.CoordinatedShutdown;
import org.apache.pekko.actor.NoSerializationVerificationNeeded;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Adapter;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.TimerScheduler;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityTypeKey;
import org.apache.pekko.pattern.StatusReply;
import org.apache.pekko.persistence.typed.PersistenceId;
import org.apache.pekko.persistence.typed.RecoveryCompleted;
import org.apache.pekko.persistence.typed.SnapshotAdapter;
import org.apache.pekko.persistence.typed.SnapshotCompleted;
import org.apache.pekko.persistence.typed.SnapshotFailed;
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
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * A partition of the queue in the cluster: a sharded event-sourced entity per partition id ({@link Partition#idOf}),
 * running the {@link Partition} state machine. The journal gets light events only (slots, attempts, ends); the tasks
 * and their requests are in the {@link TaskStore}, reached through {@link PartitionStore} in the order the decisions
 * need. Events are persisted before anyone hears of them; then the attempts go to the receivers of this node.
 * <ul>
 *   <li>Store I/O (the requests of a submitted task, the head of a lane, the requests of a finished task) runs with
 *   the other commands stashed: a partition does one thing at a time. A submission writes the task into its slot
 *   before its event and the request after it (see {@link Submission}): a request row of a waiting slot is always of
 *   its task, rows left by a failure are stale and ignored.</li>
 *   <li>The stash is bounded ({@code stash-capacity}): the commands that come while the partition is busy - a bulk of
 *   submissions of one key, results while a final result is delivered (up to {@code delivery-timeout}) - wait there;
 *   one more is refused at once with an error ({@link #BUSY}): the client repeats the submission, the worker the
 *   result. Nothing is dropped silently, nobody waits for an ask timeout.</li>
 *   <li>A final result is not persisted: the entity reads the requests of the task, delivers the result to the
 *   receivers of this node, and persists the end of the task only once all of them succeeded. A delivery that failed
 *   decides again: the result of a worker fails its {@code Complete} (the worker repeats it), the result of a deadline
 *   is decided again by a tick after {@code redeliver-after}. A receiver that is down holds its partitions.</li>
 *   <li>Done slots are released in the store as the head moves; the release is counted done only when the store
 *   confirms it - a failed one is asked again, and a snapshot keeps how far the slots are released.</li>
 *   <li>Timers: the deadline of the attempt in progress and the end of the pause ({@link Partition#nextDeadline}).</li>
 *   <li>Recovery: from the last snapshot and the events after it (both of a constant size), then the task in
 *   progress and the heads of the lanes are read from the store; then a tick (deadlines that passed while the entity
 *   was down). An attempt in progress is not handed out again: its result may still come, on any node; otherwise its
 *   deadline retries it. A partition with an erased journal starts its slots above every number it used before
 *   ({@link Partition#base}, the highest sequence number of the journal).</li>
 *   <li>Passivation: an empty entity (nothing waiting or in progress) stays for {@code idle-timeout}, then, if still
 *   empty and its pause is over, leaves nothing behind: its slots are cleared in the store, {@link Rested} with a
 *   snapshot of the empty state is persisted and the journal is erased up to it ({@link JournalEraser}) - every key
 *   and every independent task ({@code t:<task id>}) would otherwise keep its journal forever. A key whose tasks come
 *   seldom but more often than the timeout is not recovered for each of them, and its pause is known from memory;
 *   once it is gone, the pause is surely over. The entity never stops before its pause ends.
 *   Commands that come while it erases wait in the stash; after the erasure (done or not) the entity stops and sends
 *   them through sharding to its next incarnation, which starts from the journal as it is. A command may also reach
 *   it after it asked to stop: if it has work when the stop comes, it sends itself a tick through sharding. A stop it
 *   did not ask for (rebalance, the node leaving) needs no tick: the entity is remembered and starts on its new
 *   node.</li>
 * </ul>
 */
@Slf4j
final class PartitionEntity extends EventSourcedBehavior<PartitionEntity.Command, Object, Partition> {
    static final EntityTypeKey<Command> TYPE_KEY = EntityTypeKey.create(Command.class, "task-grid-partition");
    /**
     * Prefix of the error of a submission the partition refuses: the queue fails it with
     * {@link IllegalArgumentException}; other errors are of the store or {@link #BUSY}.
     */
    static final String REFUSED = "refused: ";
    /**
     * Prefix of the error of a command the partition has no room for: its stash is full. Repeat it later.
     */
    static final String BUSY = "busy: ";

    /**
     * Messages of the entity, also between nodes: serialized with Jackson (reference.conf).
     */
    sealed interface Command {
    }

    /**
     * Replies {@link StatusReply#ack()} once the request is persisted (or was there already); an error starting with
     * {@link #REFUSED} if the id of the task is taken by another payload or its priority is unknown, with {@link #BUSY}
     * if the partition has no room for it now, another error if the store failed.
     */
    record Submit(
        Task task,
        Request request,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Command {
    }

    /**
     * Replies once the result is taken: a final one - delivered and its end persisted, an error if the delivery
     * failed or the partition has no room for it now ({@link #BUSY}); at once if the attempt is not in progress (it is
     * ignored).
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
     * Event of the entity, not of the partition: it is empty and its pause is over, about to erase its journal and
     * passivate. Triggers the snapshot of the empty state - what a recovery reads if the erasure stops half way.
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
     * @param deliveryTimeout a delivery of a final result (an erasure of the journal) not done this long has failed
     * @param snapshotEvery   events between snapshots
     * @param idleTimeout     an empty entity stays this long before it passivates
     * @param stashCapacity   commands waiting while the entity is busy; one more is refused ({@link #BUSY})
     */
    record Settings(
        QueueSettings queue,
        DelayPolicy delay,
        TaskStore store,
        int prefetch,
        Duration redeliverAfter,
        Duration deliveryTimeout,
        int snapshotEvery,
        Duration idleTimeout,
        int stashCapacity
    ) {
        Settings {
            if (stashCapacity < 1) {
                throw new IllegalArgumentException("stashCapacity must be >= 1: " + stashCapacity);
            }
        }
    }

    private static final String TICK = "tick";
    private static final String IDLE = "idle";
    /**
     * A tick after a failed delivery of the result of a deadline or a failed read; apart from {@link #TICK}, which
     * follows the deadline.
     */
    private static final String RETRY = "retry";
    private static final String ERASE = "erase";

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
    private final PartitionStore store;
    /**
     * Store I/O in progress: other commands wait in the stash.
     */
    private boolean busy;
    /**
     * Commands in the stash, up to {@link Settings#stashCapacity}.
     */
    private int stashed;
    /**
     * Passivation is requested: the next stop is the answer to it.
     */
    private boolean passivating;
    /**
     * The journal has something: events or a snapshot (recovered or persisted since). A partition with nothing there
     * has nothing to erase.
     */
    private boolean dirty;
    /**
     * The sequence number of the {@link Rested} whose snapshot the erasure waits for; {@code 0} - none.
     */
    private long rested;
    /**
     * The journal was erased (or the erasure tried): the entity is stopping, commands go to its next incarnation.
     */
    private boolean forwarding;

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
        final PartitionKey id = new PartitionKey(entityId);
        this.key = Partition.keyOf(id);
        this.store = new PartitionStore(settings.store(), id);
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
     * Entity of a task: its partition key, or the task itself when it has none ({@link Partition#idOf}).
     */
    static String entityId(TaskId taskId, Map<String, String> meta) {
        return Partition.idOf(taskId, meta).value();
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
            .onCommand(Released.class, this::released)
            .onCommand(Cleared.class, this::cleared)
            .onCommand(Snapshotted.class, this::snapshotted)
            .onCommand(Erased.class, this::erased)
            .onCommand(Stop.class, this::stop)
            .onCommand(c -> forwarding, this::forward)
            .onCommand(c -> busy, this::stash)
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
            }
            dirty = true;
            return state;
        };
    }

    /**
     * {@link Rested}: the snapshot of the empty partition, kept until the erasure of the journal is done.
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
     * The commands waiting while the entity is busy: the limit the entity itself keeps ({@link #stash}).
     */
    @Override
    public Optional<Integer> stashCapacity() {
        return Optional.of(settings.stashCapacity());
    }

    /**
     * After the recovery: a partition with no history starts its slots above the numbers of its erased journal; the
     * task in progress and the heads of the lanes are read first ({@link #settle}), then a tick. The snapshot of
     * {@link Rested} starts the erasure.
     */
    @Override
    public SignalHandler<Partition> signalHandler() {
        return newSignalHandlerBuilder()
            .onSignal(RecoveryCompleted.instance(), state -> {
                if (state.isPristine()) {
                    state.base(lastSequenceNumber(context));
                } else {
                    dirty = true;
                }
                settle(state);
                if (!busy && !state.isEmpty()) {
                    context.getSelf().tell(new Tick());
                }
            })
            .onSignal(SnapshotCompleted.class, (state, completed) -> {
                if (completed.metadata().sequenceNr() == rested) {
                    context.getSelf().tell(new Snapshotted(null));
                }
            })
            .onSignal(SnapshotFailed.class, (state, failed) -> {
                if (failed.metadata().sequenceNr() == rested) {
                    context.getSelf().tell(new Snapshotted(failed.failure()));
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
        context.pipeToSelf(store.requests(submit.task().id()), (written, error) -> new Looked(submit, written, error));
        return Effect().none();
    }

    /**
     * Decided: the store prepared before the events ({@link #prepared}).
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
        context.pipeToSelf(store.prepare(submit.task().id(), submission), (ignored, error) -> new Prepared(submit, submission, error));
        return Effect().none();
    }

    /**
     * The task is in its slot: the events are persisted, then the store committed ({@link #submitted}).
     */
    private Effect<Object, Partition> prepared(Partition state, Prepared prepared) {
        final Submit submit = prepared.submit();
        if (prepared.error() != null) {
            return refuse(state, submit, StatusReply.error("store failed: " + prepared.error()));
        }
        final Submission submission = prepared.submission();
        return persist(submission.events(), applied -> {
            if (submission.put() != null) {
                applied.added(submission.put());
            }
            handOut(applied, submission.events());
            context.pipeToSelf(store.commit(submit.task().id(), submission), (ignored, error) -> new Submitted(submit, error));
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
        return unstashAll();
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
            return unstashAll();
        }
        state.loaded(loaded.read(), loaded.tasks());
        stashed = 0;
        return run(state, state.tick(now()), null).thenUnstashAll();
    }

    /**
     * A release of done slots is over: counted done if the store confirmed it, otherwise asked again by the next
     * {@link #settle}.
     */
    private Effect<Object, Partition> released(Partition state, Released released) {
        if (released.error() == null) {
            state.released(released.release());
        } else {
            log.warn("Slots not released, asked again later: key={} release={} error={}", key, released.release(), released.error());
            state.notReleased(released.release());
        }
        return Effect().none();
    }

    /**
     * A command while the entity is busy: waits in the stash; refused when the stash is full.
     */
    private Effect<Object, Partition> stash(Partition state, Command command) {
        if (stashed < settings.stashCapacity()) {
            stashed++;
            return Effect().stash();
        }
        final String error = BUSY + "partition " + entityId + " has " + stashed + " commands waiting";
        switch (command) {
            case Submit submit -> submit.replyTo().tell(StatusReply.error(error));
            case Complete complete -> complete.replyTo().tell(StatusReply.error(error));
            default -> log.debug("Stash is full, dropped (timers set it again): key={} command={}", key, command);
        }
        return Effect().none();
    }

    private Effect<Object, Partition> unstashAll() {
        stashed = 0;
        return Effect().unstashAll();
    }

    /**
     * Empty for the idle timeout: passivate, unless work came or the pause still lasts (then once it ends). A partition
     * with something in the journal clears its slots in the store first ({@link #cleared}).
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
        if (!dirty) {
            passivate();
            return Effect().none();
        }
        busy = true;
        final List<Release> clears = state.clear();
        final CompletableFuture<?>[] stages = clears.stream()
            .map(clear -> store.clear(clear).toCompletableFuture())
            .toArray(CompletableFuture[]::new);
        context.pipeToSelf(CompletableFuture.allOf(stages), (ignored, error) -> new Cleared(clears, error));
        return Effect().none();
    }

    /**
     * The store has nothing of the partition: {@link Rested} with its snapshot, then the erasure ({@link #snapshotted}).
     * The store not cleared: the journal is kept (the slots are cleared by a later passivation).
     */
    private Effect<Object, Partition> cleared(Partition state, Cleared cleared) {
        if (cleared.error() != null) {
            log.warn("Store not cleared, the journal is kept: key={} error={}", key, cleared.error());
            cleared.clears().forEach(state::notReleased);
            busy = false;
            passivate();
            return unstashAll();
        }
        cleared.clears().forEach(state::released);
        // known before the persist: the snapshot is signalled before the side effects of the event run
        rested = lastSequenceNumber(context) + 1;
        return Effect().persist(new Rested());
    }

    /**
     * The snapshot of {@link Rested} is saved: the journal is erased up to it ({@link #erased}).
     */
    private Effect<Object, Partition> snapshotted(Partition state, Snapshotted snapshotted) {
        if (snapshotted.error() != null) {
            return erased(state, new Erased(snapshotted.error()));
        }
        final ActorRef<JournalEraser.Result> replyTo = context.messageAdapter(JournalEraser.Result.class,
            result -> new Erased(result.error()));
        Adapter.actorOf(context, JournalEraser.props(persistenceId().id(), rested, replyTo));
        timers.startSingleTimer(ERASE, new Erased(new TimeoutException("no answer within " + settings.deliveryTimeout())),
            settings.deliveryTimeout());
        return Effect().none();
    }

    /**
     * The erasure is over, done or not: the entity stops; the commands that came meanwhile go to its next incarnation,
     * which recovers from the journal as it is - so it never runs on in a state the journal may no longer have.
     */
    private Effect<Object, Partition> erased(Partition state, Erased erased) {
        if (forwarding) {
            return Effect().none();
        }
        timers.cancel(ERASE);
        if (erased.error() == null) {
            log.debug("Journal erased: key={} to={}", key, rested);
        } else {
            log.warn("Journal not erased, kept: key={} error={}", key, erased.error().toString());
        }
        rested = 0;
        forwarding = true;
        busy = false;
        timers.cancel(TICK);
        timers.cancel(RETRY);
        timers.cancel(IDLE);
        passivate();
        return unstashAll();
    }

    /**
     * After the erasure: a submission or a result goes through sharding to the next incarnation (the shard holds it
     * until this one stopped); ticks are not needed there.
     */
    private Effect<Object, Partition> forward(Partition state, Command command) {
        if (command instanceof Submit || command instanceof Complete) {
            ClusterSharding.get(context.getSystem()).entityRefFor(TYPE_KEY, entityId).tell(command);
        }
        return Effect().none();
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
        if (passivating && !forwarding && !stopping && !state.isIdle(now())) {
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
        final CompletionStage<List<StoredRequest>> delivery = store.recipients(finished)
            .thenCompose(recipients -> receivers.deliver(finished.result(), recipients.stream().map(StoredRequest::request).toList())
                .thenApply(ignored -> recipients))
            .toCompletableFuture()
            .orTimeout(settings.deliveryTimeout().toMillis(), TimeUnit.MILLISECONDS);
        context.pipeToSelf(delivery, (recipients, error) -> error == null
            ? new Delivered(step, recipients, replyTo)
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
            store.delivered(taskId, delivered.recipients()).whenComplete((ignored, error) -> {
                if (error != null) {
                    log.warn("Requests of a finished task not removed, left stale: key={} task={} error={}", key, taskId, error);
                }
            });
        });
        final EffectBuilder<Object, Partition> effect = delivered.replyTo() == null
            ? persisted
            : persisted.thenRun(s -> delivered.replyTo().tell(StatusReply.ack()));
        stashed = 0;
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
        return unstashAll();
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
            context.pipeToSelf(store.release(release), (ignored, error) -> new Released(release, error));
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
                context.pipeToSelf(store.read(read), (tasks, error) -> new Loaded(read, tasks, error));
            }
        }
        if (!state.isEmpty() || busy) {
            timers.cancel(IDLE);
        } else if (!timers.isTimerActive(IDLE)) {
            timers.startSingleTimer(IDLE, new Idle(), settings.idleTimeout());
        }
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
     * @param recipients the requests it went to, to remove
     */
    private record Delivered(
        Step step,
        List<StoredRequest> recipients,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Internal {
    }

    private record NotDelivered(
        Step step,
        String error,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Internal {
    }

    /**
     * @param error {@code null} - the store released the slots
     */
    private record Released(
        Release release,
        Throwable error
    ) implements Internal {
    }

    /**
     * @param error {@code null} - the store cleared the slots
     */
    private record Cleared(
        List<Release> clears,
        Throwable error
    ) implements Internal {
    }

    /**
     * @param error {@code null} - the snapshot of {@link Rested} is saved
     */
    private record Snapshotted(Throwable error) implements Internal {
    }

    /**
     * @param error {@code null} - the journal is erased
     */
    private record Erased(Throwable error) implements Internal {
    }
}
