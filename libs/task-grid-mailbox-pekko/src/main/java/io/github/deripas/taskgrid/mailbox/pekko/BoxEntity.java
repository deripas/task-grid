package io.github.deripas.taskgrid.mailbox.pekko;

import io.github.deripas.taskgrid.mailbox.Box;
import io.github.deripas.taskgrid.mailbox.MailboxSettings;
import io.github.deripas.taskgrid.mailbox.Reservation;
import io.github.deripas.taskgrid.mailbox.box.BoxState;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.TaskResult;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.Done;
import org.apache.pekko.actor.CoordinatedShutdown;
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
import org.apache.pekko.persistence.typed.javadsl.EventHandler;
import org.apache.pekko.persistence.typed.javadsl.EventSourcedBehavior;
import org.apache.pekko.persistence.typed.javadsl.RetentionCriteria;
import org.apache.pekko.persistence.typed.javadsl.SignalHandler;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A box of the mailbox in the cluster: a sharded event-sourced entity per {@link Box} running a {@link BoxState}.
 * Reservations, results, acknowledgements and expiries are events; the subscriptions are not persisted - a subscriber
 * ({@link BoxSubscriber}, on any node) subscribes again when the box does not know it.
 * <ul>
 *   <li>Subscriptions: up to {@link MailboxSettings#subscriptions} subscribers, watched; one more is refused. A result
 *   held by nobody goes to the subscriber with the fewest held that has demand and room within its prefetch; it holds
 *   the result until it is acknowledged or the subscriber is gone (unsubscribed, its node down, subscribed again),
 *   then the result goes to another one. After a restart nobody holds anything: what is not acknowledged is sent
 *   again.</li>
 *   <li>Epochs of a subscriber: each {@link Subscribe} of a subscriber has a new epoch, and everything between the box
 *   and the subscriber carries it. The box ignores a {@code Subscribe} of an epoch it has already; the subscriber
 *   subscribes again only on an {@link BoxSubscriber.Unknown} of its current epoch and drops results of an older one
 *   (sent before it subscribed again: the box sends them again within the new demand).</li>
 *   <li>Expiry: a timer at the earliest expiry of a request persists {@link Expired}. A box with requests is
 *   remembered by sharding and stays in memory: its requests expire after a restart too.</li>
 *   <li>Passivation: an empty box without a subscriber stops after {@code idle-timeout}; the event that empties it
 *   takes a snapshot of the empty state, so the journal of a long-lived box does not grow. A request may reach it after
 *   it asked to stop: if it has requests when the stop comes, it sends itself an {@link Expire} through sharding before
 *   stopping - the shard holds it and starts the box again (remembered, with its expiry timer).</li>
 * </ul>
 */
@Slf4j
final class BoxEntity extends EventSourcedBehavior<BoxEntity.Command, BoxEntity.Event, BoxState<ActorRef<BoxSubscriber.Message>>> {
    static final EntityTypeKey<Command> TYPE_KEY = EntityTypeKey.create(Command.class, "task-grid-box");

    /**
     * Messages of the entity, also between nodes: serialized with Jackson (reference.conf).
     */
    sealed interface Command {
    }

    record Reserve(
        ClientTaskId id,
        ActorRef<StatusReply<Reservation>> replyTo
    ) implements Command {
    }

    record Release(
        ClientTaskId id,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Command {
    }

    record Put(
        ClientTaskId id,
        TaskResult result,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Command {
    }

    record Ack(
        List<ClientTaskId> ids,
        ActorRef<StatusReply<Done>> replyTo
    ) implements Command {
    }

    /**
     * The subscriber joins the box with the demand it has not been served yet; a known one of an older epoch - starts
     * over, its held results are sent again; of the same epoch - ignored.
     */
    record Subscribe(
        ActorRef<BoxSubscriber.Message> subscriber,
        long epoch,
        long demand,
        int prefetch
    ) implements Command {
    }

    record Demand(
        ActorRef<BoxSubscriber.Message> subscriber,
        long epoch,
        long n
    ) implements Command {
    }

    record Unsubscribe(ActorRef<BoxSubscriber.Message> subscriber) implements Command {
    }

    /**
     * Does the box know the subscriber: answered only when it does not.
     */
    record Heartbeat(
        ActorRef<BoxSubscriber.Message> subscriber,
        long epoch
    ) implements Command {
    }

    record SubscriberGone(ActorRef<BoxSubscriber.Message> subscriber) implements Command {
    }

    record Expire() implements Command {
    }

    /**
     * The box has been empty and without a subscriber for {@code idle-timeout}.
     */
    record Idle() implements Command {
    }

    /**
     * Stop message of sharding: passivation and rebalance.
     */
    record Stop() implements Command {
    }

    /**
     * What happened to the box; the expiry of a request is decided in its event.
     */
    sealed interface Event {
    }

    record Reserved(
        ClientTaskId id,
        long expiresAt
    ) implements Event {
    }

    record Released(ClientTaskId id) implements Event {
    }

    record Stored(
        ClientTaskId id,
        TaskResult result,
        long expiresAt
    ) implements Event {
    }

    record Acked(List<ClientTaskId> ids) implements Event {
    }

    record Expired(List<ClientTaskId> ids) implements Event {
    }

    /**
     * The requests of the box in their order: a snapshot.
     */
    record Snapshot(List<BoxState.Entry> entries) {
        Snapshot {
            entries = List.copyOf(entries);
        }
    }

    /**
     * What the boxes of this node share.
     *
     * @param box           limit and ttl of a box
     * @param snapshotEvery events between snapshots
     * @param idleTimeout   an empty box without a subscriber stays this long before it stops
     */
    record Settings(
        MailboxSettings box,
        int snapshotEvery,
        Duration idleTimeout
    ) {
    }

    private static final String EXPIRE = "expire";
    private static final String IDLE = "idle";

    private final ActorContext<Command> context;
    private final TimerScheduler<Command> timers;
    private final ActorRef<ClusterSharding.ShardCommand> shard;
    private final Settings settings;
    private final Box box;
    /**
     * The epoch of each subscriber the box knows: of its last {@link Subscribe}.
     */
    private final Map<ActorRef<BoxSubscriber.Message>, Long> epochs = new HashMap<>();
    /**
     * Passivation is requested: the next stop is the answer to it.
     */
    private boolean passivating;

    private BoxEntity(
        ActorContext<Command> context,
        TimerScheduler<Command> timers,
        String entityId,
        ActorRef<ClusterSharding.ShardCommand> shard,
        Settings settings
    ) {
        super(PersistenceId.of(TYPE_KEY.name(), entityId));
        this.context = context;
        this.timers = timers;
        this.shard = shard;
        this.settings = settings;
        this.box = Box.parse(entityId);
    }

    static Behavior<Command> create(
        String entityId,
        ActorRef<ClusterSharding.ShardCommand> shard,
        Settings settings
    ) {
        return Behaviors.setup(context -> Behaviors.withTimers(timers -> new BoxEntity(context, timers, entityId, shard, settings)));
    }

    @Override
    public BoxState<ActorRef<BoxSubscriber.Message>> emptyState() {
        return new BoxState<>(settings.box());
    }

    @Override
    public CommandHandler<Command, Event, BoxState<ActorRef<BoxSubscriber.Message>>> commandHandler() {
        return newCommandHandlerBuilder()
            .forAnyState()
            .onCommand(Reserve.class, this::reserve)
            .onCommand(Release.class, this::release)
            .onCommand(Put.class, (state, put) -> Effect()
                .persist(new Stored(put.id(), put.result(), expiry()))
                .thenRun(this::changed)
                .thenReply(put.replyTo(), s -> StatusReply.ack()))
            .onCommand(Ack.class, this::ack)
            .onCommand(Subscribe.class, this::subscribe)
            .onCommand(Demand.class, this::demand)
            .onCommand(Unsubscribe.class, (state, unsubscribe) -> {
                if (state.knows(unsubscribe.subscriber())) {
                    context.unwatch(unsubscribe.subscriber());
                    forget(state, unsubscribe.subscriber());
                }
                return Effect().none();
            })
            .onCommand(Heartbeat.class, (state, heartbeat) -> {
                if (!state.knows(heartbeat.subscriber())) {
                    heartbeat.subscriber().tell(new BoxSubscriber.Unknown(heartbeat.epoch()));
                }
                return Effect().none();
            })
            .onCommand(SubscriberGone.class, (state, gone) -> {
                if (state.knows(gone.subscriber())) {
                    forget(state, gone.subscriber());
                }
                return Effect().none();
            })
            .onCommand(Expire.class, this::expire)
            .onCommand(Idle.class, (state, idle) -> {
                if (state.isEmpty() && !state.hasSubscriptions() && !passivating) {
                    passivating = true;
                    shard.tell(new ClusterSharding.Passivate<>(context.getSelf()));
                }
                return Effect().none();
            })
            .onCommand(Stop.class, this::stop)
            .build();
    }

    @Override
    public EventHandler<BoxState<ActorRef<BoxSubscriber.Message>>, Event> eventHandler() {
        return (state, event) -> {
            switch (event) {
                case Reserved reserved -> state.reserved(reserved.id(), reserved.expiresAt());
                case Released released -> state.released(released.id());
                case Stored stored -> state.stored(stored.id(), stored.result(), stored.expiresAt());
                case Acked acked -> state.removed(acked.ids());
                case Expired expired -> state.removed(expired.ids());
            }
            return state;
        };
    }

    /**
     * The event that empties the box: the snapshot of the empty state, so that its next recovery reads only that.
     */
    @Override
    public boolean shouldSnapshot(
        BoxState<ActorRef<BoxSubscriber.Message>> state,
        Event event,
        long sequenceNr
    ) {
        return state.isEmpty();
    }

    @Override
    public RetentionCriteria retentionCriteria() {
        return RetentionCriteria.snapshotEvery(settings.snapshotEvery(), 2).withDeleteEventsOnSnapshot();
    }

    @Override
    public SignalHandler<BoxState<ActorRef<BoxSubscriber.Message>>> signalHandler() {
        return newSignalHandlerBuilder()
            .onSignal(RecoveryCompleted.instance(), this::settle)
            .build();
    }

    /**
     * The state is mutable: the snapshot store gets an immutable copy of its requests, taken on the thread of the
     * entity. The format is that of the earlier entries of the box (id, result, expiry).
     */
    @Override
    public SnapshotAdapter<BoxState<ActorRef<BoxSubscriber.Message>>> snapshotAdapter() {
        return new SnapshotAdapter<>() {
            @Override
            public Object toJournal(BoxState<ActorRef<BoxSubscriber.Message>> state) {
                return new Snapshot(state.entries());
            }

            @Override
            public BoxState<ActorRef<BoxSubscriber.Message>> fromJournal(Object from) {
                return BoxState.restore(settings.box(), ((Snapshot) from).entries());
            }
        };
    }

    private Effect<Event, BoxState<ActorRef<BoxSubscriber.Message>>> reserve(
        BoxState<ActorRef<BoxSubscriber.Message>> state,
        Reserve reserve
    ) {
        final Reservation reservation = state.reserve(reserve.id(), now());
        if (reservation == Reservation.DONE || reservation == Reservation.FULL) {
            return Effect().reply(reserve.replyTo(), StatusReply.success(reservation));
        }
        return Effect().persist(new Reserved(reserve.id(), expiry()))
            .thenRun(this::settle)
            .thenReply(reserve.replyTo(), s -> StatusReply.success(reservation));
    }

    private Effect<Event, BoxState<ActorRef<BoxSubscriber.Message>>> release(
        BoxState<ActorRef<BoxSubscriber.Message>> state,
        Release release
    ) {
        if (!state.releasable(release.id())) {
            return Effect().reply(release.replyTo(), StatusReply.ack());
        }
        return Effect().persist(new Released(release.id()))
            .thenRun(this::settle)
            .thenReply(release.replyTo(), s -> StatusReply.ack());
    }

    private Effect<Event, BoxState<ActorRef<BoxSubscriber.Message>>> ack(
        BoxState<ActorRef<BoxSubscriber.Message>> state,
        Ack ack
    ) {
        final List<ClientTaskId> ids = state.acknowledgeable(ack.ids());
        if (ids.isEmpty()) {
            return Effect().reply(ack.replyTo(), StatusReply.ack());
        }
        return Effect().persist(new Acked(ids))
            .thenRun(this::changed)
            .thenReply(ack.replyTo(), s -> StatusReply.ack());
    }

    private Effect<Event, BoxState<ActorRef<BoxSubscriber.Message>>> subscribe(
        BoxState<ActorRef<BoxSubscriber.Message>> state,
        Subscribe subscribe
    ) {
        final ActorRef<BoxSubscriber.Message> subscriber = subscribe.subscriber();
        final Long known = epochs.get(subscriber);
        if (known != null && known >= subscribe.epoch()) {
            // a repeated subscribe: the subscriber has it already
            return Effect().none();
        }
        if (!state.subscribe(subscriber, subscribe.prefetch(), subscribe.demand())) {
            subscriber.tell(new BoxSubscriber.Refused(settings.box().subscriptions(), subscribe.epoch()));
            return Effect().none();
        }
        if (known == null) {
            context.watchWith(subscriber, new SubscriberGone(subscriber));
        }
        epochs.put(subscriber, subscribe.epoch());
        changed(state);
        return Effect().none();
    }

    private Effect<Event, BoxState<ActorRef<BoxSubscriber.Message>>> demand(
        BoxState<ActorRef<BoxSubscriber.Message>> state,
        Demand demand
    ) {
        if (!state.knows(demand.subscriber())) {
            demand.subscriber().tell(new BoxSubscriber.Unknown(demand.epoch()));
            return Effect().none();
        }
        state.request(demand.subscriber(), demand.n());
        deliver(state);
        return Effect().none();
    }

    private Effect<Event, BoxState<ActorRef<BoxSubscriber.Message>>> expire(
        BoxState<ActorRef<BoxSubscriber.Message>> state,
        Expire expire
    ) {
        final List<ClientTaskId> ids = state.expired(now());
        if (ids.isEmpty()) {
            settle(state);
            return Effect().none();
        }
        return Effect().persist(new Expired(ids)).thenRun(this::changed);
    }

    /**
     * Passivation or rebalance. Requests that came after the request to passivate are not left without their expiry:
     * an {@link Expire} through sharding starts the box again (here or on its new node). A box moving to another node
     * tells its subscribers to subscribe there; not during the shutdown of the node (it would start the box again).
     */
    private Effect<Event, BoxState<ActorRef<BoxSubscriber.Message>>> stop(
        BoxState<ActorRef<BoxSubscriber.Message>> state,
        Stop stop
    ) {
        final boolean stopping = CoordinatedShutdown.get(context.getSystem()).getShutdownReason().isPresent();
        if (!stopping) {
            epochs.forEach((subscriber, epoch) -> subscriber.tell(new BoxSubscriber.Unknown(epoch)));
            if (passivating && !state.isEmpty()) {
                log.debug("Requests came while passivating, starting again: box={}", box);
                ClusterSharding.get(context.getSystem()).entityRefFor(TYPE_KEY, box.key()).tell(new Expire());
            }
        }
        return Effect().stop();
    }

    /**
     * The subscriber leaves the box: its held results go to the others.
     */
    private void forget(BoxState<ActorRef<BoxSubscriber.Message>> state, ActorRef<BoxSubscriber.Message> subscriber) {
        state.unsubscribe(subscriber);
        epochs.remove(subscriber);
        changed(state);
    }

    /**
     * After a change of the requests or the subscribers: the free results go out, the timers follow.
     */
    private void changed(BoxState<ActorRef<BoxSubscriber.Message>> state) {
        deliver(state);
        settle(state);
    }

    private void deliver(BoxState<ActorRef<BoxSubscriber.Message>> state) {
        for (BoxState.Delivery<ActorRef<BoxSubscriber.Message>> delivery : state.deliver(now())) {
            delivery.subscription().tell(new BoxSubscriber.Deliver(delivery.reply(), epochs.get(delivery.subscription())));
        }
    }

    /**
     * The expiry timer at the earliest expiry; empty and without a subscriber - the idle timer.
     */
    private void settle(BoxState<ActorRef<BoxSubscriber.Message>> state) {
        final long next = state.nextExpiry();
        if (next == Long.MAX_VALUE) {
            timers.cancel(EXPIRE);
        } else {
            timers.startSingleTimer(EXPIRE, new Expire(), Duration.ofMillis(Math.max(0, next - now())));
        }
        if (!state.isEmpty() || state.hasSubscriptions()) {
            timers.cancel(IDLE);
        } else if (!timers.isTimerActive(IDLE)) {
            timers.startSingleTimer(IDLE, new Idle(), settings.idleTimeout());
        }
    }

    private long expiry() {
        return now() + settings.box().ttl().toMillis();
    }

    private static long now() {
        return System.currentTimeMillis();
    }
}
