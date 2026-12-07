package io.github.deripas.taskgrid.worker.pekko;

import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.actor.NoSerializationVerificationNeeded;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.apache.pekko.cluster.ddata.LWWMap;
import org.apache.pekko.cluster.ddata.typed.javadsl.DistributedData;
import org.apache.pekko.cluster.ddata.typed.javadsl.Replicator;
import org.apache.pekko.cluster.ddata.typed.javadsl.ReplicatorMessageAdapter;
import org.apache.pekko.cluster.typed.Cluster;

import java.util.Map;

/**
 * Passes a result or a "not started" attempt that came to a node without a pool of its kind to the pools of the
 * kind elsewhere: one read of the directory of the kind (local replica of Distributed Data), then the node of the
 * worker, or all the nodes when the worker is not there. One actor per node; a node never creates a pool for a kind
 * named only by the meta of a runner.
 */
@Slf4j
final class Relay extends AbstractBehavior<Relay.Command> {
    interface Command {
    }

    /**
     * Pass {@code message} (marked as relayed) to the pool that holds the worker.
     */
    record Pass(
        Kind kind,
        WorkerId workerId,
        NodePool.Command message
    ) implements Command, NoSerializationVerificationNeeded {
    }

    private final ReplicatorMessageAdapter<Command, LWWMap<String, NodePool.Entry>> replicator;
    private final String self;

    private Relay(
        ActorContext<Command> context,
        ReplicatorMessageAdapter<Command, LWWMap<String, NodePool.Entry>> replicator
    ) {
        super(context);
        this.replicator = replicator;
        this.self = Cluster.get(context.getSystem()).selfMember().address().toString();
    }

    static Behavior<Command> create() {
        return Behaviors.setup(context ->
            DistributedData.<Command, LWWMap<String, NodePool.Entry>>withReplicatorMessageAdapter(replicator ->
                new Relay(context, replicator)));
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(Pass.class, this::pass)
            .onMessage(Read.class, this::read)
            .build();
    }

    private Behavior<Command> pass(Pass pass) {
        replicator.askGet(replyTo -> new Replicator.Get<>(NodePool.key(pass.kind()), Replicator.readLocal(), replyTo),
            response -> new Read(pass, response instanceof Replicator.GetSuccess<LWWMap<String, NodePool.Entry>> success
                ? success.get(NodePool.key(pass.kind())).getEntries()
                : Map.of()));
        return this;
    }

    private Behavior<Command> read(Read read) {
        final Pass pass = read.pass();
        final Directory directory = new Directory(self);
        directory.update(read.entries());
        final String node = directory.nodeOf(pass.workerId());
        if (node != null) {
            directory.entry(node).pool().tell(pass.message());
        } else if (directory.entries().isEmpty()) {
            log.warn("No pool of the kind in the cluster, its attempt is left to the queue: kind={} worker={}", pass.kind(),
                pass.workerId());
        } else {
            directory.entries().forEach(entry -> entry.pool().tell(pass.message()));
        }
        return this;
    }

    private record Read(
        Pass pass,
        Map<String, NodePool.Entry> entries
    ) implements Command, NoSerializationVerificationNeeded {
    }
}
