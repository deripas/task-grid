package io.github.deripas.taskgrid.worker.pekko;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Assignment;
import io.github.deripas.taskgrid.worker.AttemptCallback;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.Worker;
import io.github.deripas.taskgrid.worker.remote.domain.Load;
import io.github.deripas.taskgrid.worker.remote.domain.RunnerHello;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.pool.Allocator;
import io.github.deripas.taskgrid.worker.remote.port.SessionChannel;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.actor.NoSerializationVerificationNeeded;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.PostStop;
import org.apache.pekko.actor.typed.PreRestart;
import org.apache.pekko.actor.typed.SupervisorStrategy;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.apache.pekko.actor.typed.javadsl.TimerScheduler;
import org.apache.pekko.cluster.MemberStatus;
import org.apache.pekko.cluster.ddata.Key;
import org.apache.pekko.cluster.ddata.LWWMap;
import org.apache.pekko.cluster.ddata.LWWMapKey;
import org.apache.pekko.cluster.ddata.SelfUniqueAddress;
import org.apache.pekko.cluster.ddata.typed.javadsl.DistributedData;
import org.apache.pekko.cluster.ddata.typed.javadsl.Replicator;
import org.apache.pekko.cluster.ddata.typed.javadsl.ReplicatorMessageAdapter;
import org.apache.pekko.cluster.typed.Cluster;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The pool of a kind on this node: one actor per kind and node, created with the first session or attempt of the kind.
 * Kinds are independent: no shard coordinator, a directory key of their own.
 * <ul>
 *   <li>Sessions: the {@link Allocator} over the sessions of the runners connected to this node - credit, drain, the
 *   attempts of a process, balance; credit never leaves the node. The pool lives and dies with its sessions.</li>
 *   <li>Directory: each node writes its own entry of the kind - its pool, its open sessions (worker id, capacity), free
 *   credit ({@link Allocator#free}) - into a map of Distributed Data, every {@code load-interval} when it changed. A
 *   pool gone (its node removed) is dropped by the nodes that watch it. After a stop of the whole cluster the directory
 *   is built again by the runners that connect. This node's view of it - {@link Directory}.</li>
 *   <li>Routing ({@link Router}): an attempt of the queue on this node goes to the node of the best runner by HRW over
 *   the directory (with an affinity key) or to the better of two random nodes with sessions by free credit; the attempt
 *   waits for credit there ({@link Allocator#place}) and is given back when not sent in time - then another node; the
 *   last of {@link RemoteSettings#PLACEMENTS} tries waits up to assign-timeout and the RETRY comes from that node. No
 *   node with sessions (none in the cluster, or the directory has not come yet) - the attempt is parked here until one
 *   appears, at most assign-timeout, and counts as waiting (the pool scales up from zero by it). One parked attempt per
 *   task: of two, the higher number stays, the other is accepted and dropped.</li>
 *   <li>An offer not answered (its node gone, the message lost) completes the assign as accepted and reports nothing:
 *   the attempt may run there, the queue retries it after its attempt timeout.</li>
 *   <li>Results and "not started" come to any node: the pool that holds the process frees the attempt; one that does not
 *   know it passes it to the node of the worker by the directory, or to all the nodes when the worker is not there (its
 *   session is lost, or it is here after a move - its attempts are with the pool of its previous node).</li>
 *   <li>Balance ({@link Balancer}): every {@code balance-interval} this pool moves one of its sessions away when it
 *   holds at least two sessions more than another node that takes sessions: up, of the {@code session-role} (when
 *   set), with an entry in the directory of the kind. Moves without progress back off.</li>
 *   <li>Load: this node exports the load of its own pool ({@link Allocator#load}); the sum over the nodes is the pool of
 *   the kind.</li>
 *   <li>Idle - no session, nothing waiting, parked or in progress, no offer on its way - for {@code idle-timeout}: the
 *   pool retires. It is dropped from the node ({@link Host#retired}) and from the directory, forwards what still comes
 *   to it to the next pool of the kind for {@code ask-margin} (a session that joins through it is bound to that pool),
 *   then stops.</li>
 * </ul>
 * A failure of the actor closes its sessions (the runners connect again) and restarts it.
 */
@Slf4j
final class NodePool extends AbstractBehavior<NodePool.Command> {
    /**
     * Messages of the pool; those from other nodes are serialized with Jackson (reference.conf).
     */
    sealed interface Command {
    }

    /**
     * What the pools of a node get from it.
     */
    interface Host {
        /**
         * The load of the pool of the kind on this node.
         */
        void load(Kind kind, Load load);

        /**
         * The pool stops: it is not the pool of the kind any more, its load is dropped.
         */
        void retired(Kind kind, ActorRef<Command> pool);

        /**
         * The pool of the kind now, created when there is none.
         */
        ActorRef<Command> pool(Kind kind);
    }

    /**
     * An attempt of the queue on this node.
     */
    record Assign(
        Attempt attempt,
        CompletableFuture<Assignment> reply
    ) implements Command, NoSerializationVerificationNeeded {
    }

    /**
     * A session of a runner opens on this node.
     *
     * @param route the pool the session sends its messages to; a retiring pool binds it to the next one
     */
    record Join(
        String sessionId,
        RunnerHello hello,
        SessionChannel channel,
        AtomicReference<ActorRef<Command>> route
    ) implements Command, NoSerializationVerificationNeeded {
    }

    record Credit(
        String sessionId,
        long limit
    ) implements Command, NoSerializationVerificationNeeded {
    }

    record Drain(String sessionId) implements Command, NoSerializationVerificationNeeded {
    }

    /**
     * The stream of the session is over on the side of the runner.
     */
    record Leave(
        String sessionId,
        String reason
    ) implements Command, NoSerializationVerificationNeeded {
    }

    /**
     * An attempt from the pool of another node: {@code last} - wait up to assign-timeout instead of giving it back.
     */
    record Offer(
        Attempt attempt,
        boolean last,
        ActorRef<Outcome> replyTo
    ) implements Command {
    }

    /**
     * The answer to an offer: sent to a runner (or given up as a RETRY by the last one), or given back, not written.
     */
    record Outcome(
        boolean placed,
        String reason
    ) {
    }

    /**
     * A result of the attempt came, to any node; {@code relayed} - passed by another pool.
     */
    record Completed(
        WorkerId workerId,
        TaskId taskId,
        int attempt,
        boolean relayed
    ) implements Command {
    }

    /**
     * The runner did not call the handler for the attempt, reported to any node; {@code relayed} - passed by another
     * pool.
     */
    record NotStarted(
        WorkerId workerId,
        TaskId taskId,
        int attempt,
        boolean relayed
    ) implements Command {
    }

    /**
     * The entry of a node in the directory of the kind.
     *
     * @param pool     the pool of the kind on the node
     * @param sessions its open sessions
     * @param free     credit not used yet minus the attempts waiting for it
     */
    record Entry(
        ActorRef<Command> pool,
        List<Runner> sessions,
        long free
    ) {
    }

    record Runner(
        WorkerId workerId,
        int capacity
    ) {
    }

    /**
     * What the pools of this node share.
     *
     * @param remote          the rules of the pool: waits, timeouts, the tick, the fence
     * @param loadInterval    how often the entry of the node is written (when it changed) and the load exported
     * @param balanceInterval how often the sessions are balanced over the nodes, at most one move each time
     * @param askMargin       an offer waits for its answer as long as the other pool may hold it plus this; a retiring
     *                        pool forwards what comes to it this long
     * @param idleTimeout     a pool with nothing to do this long stops
     * @param sessionRole     only the nodes of this role take sessions (balance); empty - every node
     * @param callback        results of the attempts the pool gives up (RETRY): to the queue, through this node
     * @param host            the node: the load of its pools, the pools of the kinds
     * @param clock           time of the allocator
     */
    record Settings(
        RemoteSettings remote,
        Duration loadInterval,
        Duration balanceInterval,
        Duration askMargin,
        Duration idleTimeout,
        String sessionRole,
        AttemptCallback callback,
        Host host,
        Clock clock
    ) {
    }

    private record Answered(
        Attempt attempt,
        CompletableFuture<Assignment> reply,
        Set<String> tried,
        Outcome outcome,
        Throwable failure
    ) implements Command, NoSerializationVerificationNeeded {
    }

    private record GivenBack(
        Attempt attempt,
        CompletableFuture<Assignment> reply,
        Set<String> tried
    ) implements Command, NoSerializationVerificationNeeded {
    }

    private record DirectoryChanged(Map<String, Entry> entries) implements Command, NoSerializationVerificationNeeded {
    }

    private record Updated() implements Command, NoSerializationVerificationNeeded {
    }

    private record PoolGone(
        String node,
        ActorRef<Command> pool
    ) implements Command, NoSerializationVerificationNeeded {
    }

    private record Parked(
        Attempt attempt,
        CompletableFuture<Assignment> reply,
        long since
    ) {
    }

    private record Tick() implements Command, NoSerializationVerificationNeeded {
    }

    private record Publish() implements Command, NoSerializationVerificationNeeded {
    }

    private record Balance() implements Command, NoSerializationVerificationNeeded {
    }

    private record Stop() implements Command, NoSerializationVerificationNeeded {
    }

    private final Kind kind;
    private final Settings settings;
    private final TimerScheduler<Command> timers;
    private final ReplicatorMessageAdapter<Command, LWWMap<String, Entry>> replicator;
    private final Key<LWWMap<String, Entry>> key;
    private final SelfUniqueAddress selfAddress;
    private final Cluster cluster;
    private final String self;
    private final Allocator allocator;
    private final Directory directory;
    private final Router router;
    private final Balancer balancer = new Balancer();
    private final Set<ActorRef<Command>> watched = new HashSet<>();
    /**
     * Attempts of the queue on this node with no node to go to yet.
     */
    private final Map<TaskId, Parked> parked = new LinkedHashMap<>();
    private Entry published;
    /**
     * Offers to other pools waiting for their answer.
     */
    private int offers;
    /**
     * Since when the pool has nothing to do; -1 - busy.
     */
    private long idleSince = -1;

    private NodePool(
        ActorContext<Command> context,
        TimerScheduler<Command> timers,
        ReplicatorMessageAdapter<Command, LWWMap<String, Entry>> replicator,
        Kind kind,
        Settings settings
    ) {
        super(context);
        this.kind = kind;
        this.settings = settings;
        this.timers = timers;
        this.replicator = replicator;
        this.key = key(kind);
        this.selfAddress = DistributedData.get(context.getSystem()).selfUniqueAddress();
        this.cluster = Cluster.get(context.getSystem());
        this.self = cluster.selfMember().address().toString();
        this.allocator = new Allocator(kind, settings.remote(), settings.callback());
        this.directory = new Directory(self);
        this.router = new Router(self, settings.remote(), settings.askMargin(), new SplittableRandom());
    }

    static Behavior<Command> create(Kind kind, Settings settings) {
        final Behavior<Command> pool = Behaviors.setup(context -> Behaviors.withTimers(timers ->
            DistributedData.<Command, LWWMap<String, Entry>>withReplicatorMessageAdapter(replicator -> {
                timers.startTimerWithFixedDelay(new Tick(), settings.remote().tick());
                timers.startTimerWithFixedDelay(new Publish(), settings.loadInterval());
                timers.startTimerWithFixedDelay(new Balance(), settings.balanceInterval());
                final NodePool behavior = new NodePool(context, timers, replicator, kind, settings);
                replicator.subscribe(behavior.key, change -> change instanceof Replicator.Changed<LWWMap<String, Entry>> changed
                    ? new DirectoryChanged(changed.get(behavior.key).getEntries())
                    : new DirectoryChanged(Map.of()));
                log.info("Pool started: kind={} node={}", kind, behavior.self);
                return behavior;
            })));
        return Behaviors.supervise(pool).onFailure(SupervisorStrategy.restart());
    }

    /**
     * The key of the directory of the kind in Distributed Data.
     */
    static Key<LWWMap<String, Entry>> key(Kind kind) {
        return LWWMapKey.create("task-grid-worker-directory-" + kind.value());
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(Assign.class, assign -> {
                route(assign.attempt(), assign.reply(), Set.of());
                return this;
            })
            .onMessage(Offer.class, this::offer)
            .onMessage(Answered.class, this::answered)
            .onMessage(GivenBack.class, back -> {
                route(back.attempt(), back.reply(), back.tried());
                return this;
            })
            .onMessage(Join.class, join -> {
                allocator.join(join.sessionId(), join.hello(), join.channel(), now());
                unpark();
                return this;
            })
            .onMessage(Credit.class, credit -> {
                allocator.credited(credit.sessionId(), credit.limit(), now());
                return this;
            })
            .onMessage(Drain.class, drain -> {
                allocator.drain(drain.sessionId(), now());
                return this;
            })
            .onMessage(Leave.class, leave -> {
                allocator.leave(leave.sessionId(), leave.reason(), now());
                return this;
            })
            .onMessage(Completed.class, this::completed)
            .onMessage(NotStarted.class, this::notStarted)
            .onMessage(DirectoryChanged.class, this::directory)
            .onMessage(PoolGone.class, this::poolGone)
            .onMessage(Updated.class, updated -> this)
            .onMessage(Tick.class, tick -> {
                allocator.tick(now());
                expireParked();
                return this;
            })
            .onMessage(Publish.class, publish -> publish())
            .onMessage(Balance.class, balance -> balance())
            .onSignal(PreRestart.class, signal -> close("the pool of kind " + kind + " failed"))
            .onSignal(PostStop.class, signal -> close("the pool of kind " + kind + " stops"))
            .build();
    }

    private void route(
        Attempt attempt,
        CompletableFuture<Assignment> reply,
        Set<String> tried
    ) {
        final String affinityKey = attempt.task().meta().get(Worker.AFFINITY_KEY);
        switch (router.route(affinityKey, tried, allocator.openSessions().keySet(), allocator.free(), directory)) {
            case Router.Park _ -> park(attempt, reply);
            case Router.WaitHere _ -> allocator.assign(attempt, reply, now());
            case Router.To to when to.node().equals(self) -> placeHere(attempt, reply, to.last(), to.tried());
            case Router.To to -> {
                directory.offered(to.node());
                offers++;
                getContext().ask(Outcome.class, directory.entry(to.node()).pool(), to.timeout(),
                    replyTo -> new Offer(attempt, to.last(), replyTo),
                    (outcome, failure) -> new Answered(attempt, reply, to.tried(), outcome, failure));
            }
        }
    }

    /**
     * No node with sessions: the attempt waits here. One per task - the higher number stays.
     */
    private void park(Attempt attempt, CompletableFuture<Assignment> reply) {
        final TaskId taskId = attempt.task().id();
        final Parked existing = parked.get(taskId);
        if (existing != null) {
            if (existing.attempt().number() >= attempt.number()) {
                log.warn("Attempt already parked, the other one dropped: kind={} task={} parked={} dropped={}", kind, taskId,
                    existing.attempt().number(), attempt.number());
                reply.complete(new Assignment.Accepted());
                return;
            }
            log.warn("Parked attempt superseded by a newer one of its task, dropped: kind={} task={} dropped={} parked={}", kind,
                taskId, existing.attempt().number(), attempt.number());
            existing.reply().complete(new Assignment.Accepted());
            parked.remove(taskId);
        }
        parked.put(taskId, new Parked(attempt, reply, now()));
    }

    private void placeHere(
        Attempt attempt,
        CompletableFuture<Assignment> reply,
        boolean last,
        Set<String> tried
    ) {
        if (last) {
            allocator.assign(attempt, reply, now());
            return;
        }
        final CompletableFuture<Assignment> placed = new CompletableFuture<>();
        // completed on this thread, inside the allocator: another try goes through the mailbox
        placed.thenAccept(assignment -> {
            if (assignment instanceof Assignment.Accepted) {
                reply.complete(assignment);
            } else {
                getContext().getSelf().tell(new GivenBack(attempt, reply, tried));
            }
        });
        allocator.place(attempt, placed, now());
    }

    private Behavior<Command> offer(Offer offer) {
        final CompletableFuture<Assignment> placed = new CompletableFuture<>();
        placed.thenAccept(assignment -> offer.replyTo().tell(assignment instanceof Assignment.Rejected rejected
            ? new Outcome(false, rejected.reason())
            : new Outcome(true, null)));
        if (offer.last()) {
            allocator.assign(offer.attempt(), placed, now());
        } else {
            allocator.place(offer.attempt(), placed, now());
        }
        return this;
    }

    private Behavior<Command> answered(Answered answered) {
        offers--;
        if (answered.failure() != null) {
            log.warn("Offer not answered, the attempt is left to the attempt timeout of the queue: kind={} task={} "
                + "attempt={} error={}", kind, answered.attempt().task().id(), answered.attempt().number(),
                String.valueOf(answered.failure()));
            answered.reply().complete(new Assignment.Accepted());
        } else if (answered.outcome().placed()) {
            answered.reply().complete(new Assignment.Accepted());
        } else {
            log.debug("Offer given back: kind={} task={} reason={}", kind, answered.attempt().task().id(),
                answered.outcome().reason());
            route(answered.attempt(), answered.reply(), answered.tried());
        }
        return this;
    }

    private Behavior<Command> completed(Completed completed) {
        if (!allocator.completed(completed.workerId(), completed.taskId(), completed.attempt()) && !completed.relayed()) {
            relay(completed.workerId(), new Completed(completed.workerId(), completed.taskId(), completed.attempt(), true));
        }
        return this;
    }

    private Behavior<Command> notStarted(NotStarted notStarted) {
        if (allocator.notStarted(notStarted.workerId(), notStarted.taskId(), notStarted.attempt(), now())) {
            return this;
        }
        if (notStarted.relayed()) {
            log.warn("Unknown attempt not started, left to the queue: kind={} worker={} task={} attempt={}", kind,
                notStarted.workerId(), notStarted.taskId(), notStarted.attempt());
        } else {
            relay(notStarted.workerId(), new NotStarted(notStarted.workerId(), notStarted.taskId(), notStarted.attempt(), true));
        }
        return this;
    }

    /**
     * To the node of the worker by the directory; not there (its session is lost) - to all the nodes.
     */
    private void relay(WorkerId workerId, Command message) {
        final String node = directory.nodeOf(workerId);
        if (node != null) {
            directory.entry(node).pool().tell(message);
        } else {
            directory.entries().forEach(entry -> entry.pool().tell(message));
        }
    }

    /**
     * There is a node with sessions now: the parked attempts go.
     */
    private void unpark() {
        if (parked.isEmpty() || (allocator.openSessions().isEmpty() && directory.withSessions().isEmpty())) {
            return;
        }
        final List<Parked> going = List.copyOf(parked.values());
        parked.clear();
        going.forEach(p -> route(p.attempt(), p.reply(), Set.of()));
    }

    /**
     * No node with sessions within assign-timeout: a technical failure, the queue retries the attempt.
     */
    private void expireParked() {
        final long expireBefore = now() - settings.remote().assignTimeout().toMillis();
        final Iterator<Parked> it = parked.values().iterator();
        while (it.hasNext()) {
            final Parked p = it.next();
            if (p.since() < expireBefore) {
                it.remove();
                p.reply().complete(new Assignment.Accepted());
                settings.callback().complete(AttemptResult.retry(p.attempt(), "no credit from runners of kind " + kind
                    + " within " + settings.remote().assignTimeout()));
            }
        }
    }

    private Behavior<Command> directory(DirectoryChanged changed) {
        directory.update(changed.entries()).forEach((node, entry) -> {
            if (watched.add(entry.pool())) {
                getContext().watchWith(entry.pool(), new PoolGone(node, entry.pool()));
            }
        });
        unpark();
        return this;
    }

    /**
     * The pool of another node is gone (the node is removed, or the pool retired): its entry is dropped, here and in the
     * directory.
     */
    private Behavior<Command> poolGone(PoolGone gone) {
        watched.remove(gone.pool());
        if (directory.drop(gone.node(), gone.pool())) {
            log.info("Pool of another node gone: kind={} node={}", kind, gone.node());
            removeEntry(gone.node(), gone.pool());
        }
        return this;
    }

    /**
     * The entry of this node, when it changed; the load of this node; retires when idle long enough.
     */
    private Behavior<Command> publish() {
        final List<Runner> sessions = new ArrayList<>();
        allocator.openSessions().forEach((workerId, capacity) -> sessions.add(new Runner(workerId, capacity)));
        final Entry entry = new Entry(getContext().getSelf(), List.copyOf(sessions), allocator.free());
        if (!entry.equals(published)) {
            published = entry;
            replicator.askUpdate(replyTo -> new Replicator.Update<>(key, LWWMap.create(), Replicator.writeLocal(), replyTo,
                map -> map.put(selfAddress, self, entry)), response -> new Updated());
        }
        final Load load = allocator.load();
        settings.host().load(kind, new Load(load.waiting() + parked.size(), load.busy(), load.capacity()));
        if (!allocator.idle() || !parked.isEmpty() || offers > 0) {
            idleSince = -1;
        } else if (idleSince < 0) {
            idleSince = now();
        } else if (now() - idleSince >= settings.idleTimeout().toMillis()) {
            return retire();
        }
        return this;
    }

    /**
     * Moves a session of this node away when it holds at least two more than another node that takes sessions.
     */
    private Behavior<Command> balance() {
        final int mine = allocator.openSessions().size();
        final List<Integer> others = new ArrayList<>();
        final String role = settings.sessionRole();
        for (org.apache.pekko.cluster.Member member : cluster.state().getMembers()) {
            final Entry entry = directory.entry(member.address().toString());
            if (entry != null && member.status() == MemberStatus.up() && (role.isEmpty() || member.hasRole(role))) {
                others.add(entry.sessions().size());
            }
        }
        if (balancer.move(mine, others)) {
            log.info("Sessions balanced: kind={} node={} sessions={} others={}", kind, self, mine, others);
            allocator.moveIdlest(now());
        }
        return this;
    }

    /**
     * Nothing to do for idle-timeout: dropped from the node and from the directory; what still comes is forwarded to
     * the next pool of the kind for ask-margin, then the actor stops.
     */
    private Behavior<Command> retire() {
        log.info("Pool idle, retires: kind={} node={} idleFor={}", kind, self, settings.idleTimeout());
        settings.host().retired(kind, getContext().getSelf());
        removeEntry(self, getContext().getSelf());
        timers.cancelAll();
        timers.startSingleTimer(new Stop(), settings.askMargin());
        return Behaviors.receive(Command.class)
            .onMessage(Stop.class, stop -> Behaviors.stopped())
            .onMessage(Command.class, command -> {
                forward(command);
                return Behaviors.same();
            })
            .onSignal(PostStop.class, signal -> close("the pool of kind " + kind + " retired"))
            .build();
    }

    /**
     * What a retired pool still gets goes to the next pool of the kind; a session that joins is bound to it.
     */
    private void forward(Command command) {
        switch (command) {
            case Join join -> {
                final ActorRef<Command> next = settings.host().pool(kind);
                next.tell(join);
                join.route().set(next);
            }
            case Assign _, Offer _, GivenBack _, Credit _, Drain _, Leave _, Completed _, NotStarted _ ->
                settings.host().pool(kind).tell(command);
            default -> {
                // timers, the directory and answers for a busy pool: nothing of it is needed any more
            }
        }
    }

    /**
     * Drops the entry of the node from the directory, if it is still the entry of that pool.
     */
    private void removeEntry(String node, ActorRef<Command> pool) {
        replicator.askUpdate(replyTo -> new Replicator.Update<>(key, LWWMap.create(), Replicator.writeLocal(), replyTo,
            map -> map.getEntries().containsKey(node) && map.getEntries().get(node).pool().equals(pool)
                ? map.remove(selfAddress, node)
                : map), response -> new Updated());
    }

    /**
     * The sessions are closed, the waiting attempts given up (RETRY) or back; parked ones are retried.
     */
    private Behavior<Command> close(String reason) {
        allocator.close(reason);
        parked.values().forEach(p -> {
            p.reply().complete(new Assignment.Accepted());
            settings.callback().complete(AttemptResult.retry(p.attempt(), reason));
        });
        parked.clear();
        return this;
    }

    private long now() {
        return settings.clock().millis();
    }
}
