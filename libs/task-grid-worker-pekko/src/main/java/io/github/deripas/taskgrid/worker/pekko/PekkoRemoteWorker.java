package io.github.deripas.taskgrid.worker.pekko;

import com.typesafe.config.Config;
import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Assignment;
import io.github.deripas.taskgrid.worker.AttemptCallback;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.Worker;
import io.github.deripas.taskgrid.worker.remote.domain.InlinePayload;
import io.github.deripas.taskgrid.worker.remote.domain.Load;
import io.github.deripas.taskgrid.worker.remote.domain.RunnerHello;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.port.PoolLoad;
import io.github.deripas.taskgrid.worker.remote.port.Runners;
import io.github.deripas.taskgrid.worker.remote.port.Session;
import io.github.deripas.taskgrid.worker.remote.port.SessionChannel;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.Props;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Worker for handlers behind runner in a Pekko cluster. A runner connects to one node, any of them; the pool
 * of a kind on that node holds its session ({@link NodePool}, an actor per kind and node). An attempt of the queue on
 * any node goes to the node of a runner of its kind chosen by the directory of the kind (HRW of the affinity key, or
 * free credit), so the affinity key holds over all the runners of the cluster. Results come to any node: they go to
 * the queue on the node they came to.
 * <p>
 * A pool is created by the first attempt or session of its kind on this node and stops after {@code idle-timeout}
 * without anything to do; a result or a "not started" attempt does not create one (the meta of a runner may name any
 * kind): without a pool of its kind here it goes to the pools of the kind on the other nodes by the directory of the
 * kind ({@link Relay}), and a result to the queue as well.
 * <p>
 * The cluster is created by the application; settings of this library - {@code task-grid.worker.pekko}
 * (reference.conf). Register it as the worker of the queue on every node (Dispatcher of the core) and give it to the
 * gRPC adapter ({@code NodeService}) as {@link Runners}.
 */
@Slf4j
public final class PekkoRemoteWorker implements Worker, Runners, PoolLoad {
    private final ActorSystem<?> system;
    private final List<AttemptCallback> callbacks = new CopyOnWriteArrayList<>();
    private final Map<Kind, ActorRef<NodePool.Command>> pools = new ConcurrentHashMap<>();
    private final Map<Kind, Load> loads = new ConcurrentHashMap<>();
    /**
     * Names of the pool actors: a retiring pool may still live when the next one of its kind starts.
     */
    private final AtomicLong generation = new AtomicLong();
    private final NodePool.Settings settings;
    /**
     * Passes results and "not started" attempts of kinds without a pool here to the pools of other nodes.
     */
    private final ActorRef<Relay.Command> relay;

    private PekkoRemoteWorker(
        ActorSystem<?> system,
        RemoteSettings settings,
        Clock clock
    ) {
        final Config config = system.settings().config().getConfig("task-grid.worker.pekko");
        this.system = system;
        this.settings = new NodePool.Settings(settings, config.getDuration("load-interval"), config.getDuration("balance-interval"),
            config.getDuration("ask-margin"), config.getDuration("idle-timeout"), config.getString("session-role"), this::report,
            new Pools(), clock);
        this.relay = system.systemActorOf(Relay.create(), "task-grid-worker-relay", Props.empty());
    }

    /**
     * The worker of this node: before the node takes attempts of its queue and sessions of runners.
     */
    public static PekkoRemoteWorker start(ActorSystem<?> system, RemoteSettings settings) {
        return start(system, settings, Clock.systemUTC());
    }

    /**
     * Accepted when the attempt is sent to a runner or given up as a RETRY. An offer to another node not answered -
     * accepted, nothing reported: the attempt may still run there, a RETRY now could run it twice at the same time; the
     * queue retries it after its attempt timeout.
     */
    @Override
    public CompletionStage<Assignment> assign(Attempt attempt) {
        final Kind kind = Kind.of(attempt.task().meta());
        if (kind == null) {
            return CompletableFuture.completedFuture(new Assignment.Rejected("no kind in task meta"));
        }
        if (InlinePayload.of(attempt) == null) {
            return CompletableFuture.completedFuture(new Assignment.Rejected(InlinePayload.REQUIRED));
        }
        final CompletableFuture<Assignment> reply = new CompletableFuture<>();
        pool(kind).tell(new NodePool.Assign(attempt, reply));
        return reply;
    }

    /**
     * Results are reported on a thread of the actor system: the callback must not block.
     */
    @Override
    public void onComplete(AttemptCallback callback) {
        callbacks.add(callback);
    }

    /**
     * The session sends its messages to the pool that holds it: the pool of the kind now, or the next one when that
     * pool retires meanwhile.
     */
    @Override
    public Session connect(RunnerHello hello, SessionChannel channel) {
        final String sessionId = UUID.randomUUID().toString();
        final AtomicReference<ActorRef<NodePool.Command>> route = new AtomicReference<>(pool(hello.kind()));
        route.get().tell(new NodePool.Join(sessionId, hello, channel, route));
        return new Session() {
            @Override
            public void credit(long limit) {
                route.get().tell(new NodePool.Credit(sessionId, limit));
            }

            @Override
            public void drain() {
                route.get().tell(new NodePool.Drain(sessionId));
            }

            @Override
            public void closed(String reason) {
                route.get().tell(new NodePool.Leave(sessionId, reason));
            }
        };
    }

    /**
     * Goes to the queue from this node; the pool that holds the runner frees the attempt.
     */
    @Override
    public CompletionStage<Void> complete(WorkerId workerId, AttemptResult result) {
        final Kind kind = Kind.of(result.meta());
        final ActorRef<NodePool.Command> pool = existing(kind);
        if (pool != null) {
            pool.tell(new NodePool.Completed(workerId, result.taskId(), result.attempt(), false));
        } else if (kind != null) {
            relay.tell(new Relay.Pass(kind, workerId, new NodePool.Completed(workerId, result.taskId(), result.attempt(), true)));
        }
        return report(result);
    }

    @Override
    public void notStarted(
        WorkerId workerId,
        TaskId taskId,
        int attempt,
        Map<String, String> meta
    ) {
        final Kind kind = Kind.of(meta);
        final ActorRef<NodePool.Command> pool = existing(kind);
        if (pool != null) {
            pool.tell(new NodePool.NotStarted(workerId, taskId, attempt, false));
        } else if (kind != null) {
            relay.tell(new Relay.Pass(kind, workerId, new NodePool.NotStarted(workerId, taskId, attempt, true)));
        } else {
            log.warn("Attempt not started without a kind in its meta, left to the queue: worker={} task={} attempt={}",
                workerId, taskId, attempt);
        }
    }

    /**
     * The load of the pools of this node: its sessions and the attempts waiting here.
     */
    @Override
    public Map<Kind, Load> load() {
        return Map.copyOf(loads);
    }

    /**
     * With the clock of the pools (tests).
     */
    static PekkoRemoteWorker start(
        ActorSystem<?> system,
        RemoteSettings settings,
        Clock clock
    ) {
        return new PekkoRemoteWorker(system, settings, clock);
    }

    /**
     * The pool of the kind on this node, created with its first use.
     */
    private ActorRef<NodePool.Command> pool(Kind kind) {
        return pools.computeIfAbsent(kind, k -> system.systemActorOf(NodePool.create(k, settings),
            "task-grid-worker-pool-" + URLEncoder.encode(k.value(), StandardCharsets.UTF_8) + "-" + generation.incrementAndGet(),
            Props.empty()));
    }

    /**
     * The pool of the kind on this node if there is one; {@code null} - none, or no kind.
     */
    private ActorRef<NodePool.Command> existing(Kind kind) {
        return kind == null
            ? null
            : pools.get(kind);
    }

    /**
     * Completes when all callbacks have taken the result.
     */
    private CompletableFuture<Void> report(AttemptResult result) {
        final List<CompletableFuture<Void>> stages = new ArrayList<>(callbacks.size());
        for (AttemptCallback callback : callbacks) {
            try {
                stages.add(callback.complete(result).toCompletableFuture());
            } catch (RuntimeException e) {
                log.error("Attempt callback failed: task={} attempt={}", result.taskId(), result.attempt(), e);
                stages.add(CompletableFuture.failedFuture(e));
            }
        }
        return CompletableFuture.allOf(stages.toArray(CompletableFuture[]::new));
    }

    /**
     * The pools of this node as their host.
     */
    private final class Pools implements NodePool.Host {
        @Override
        public void load(Kind kind, Load load) {
            loads.put(kind, load);
        }

        @Override
        public void retired(Kind kind, ActorRef<NodePool.Command> pool) {
            if (pools.remove(kind, pool)) {
                loads.remove(kind);
            }
        }

        @Override
        public ActorRef<NodePool.Command> pool(Kind kind) {
            return PekkoRemoteWorker.this.pool(kind);
        }
    }
}
