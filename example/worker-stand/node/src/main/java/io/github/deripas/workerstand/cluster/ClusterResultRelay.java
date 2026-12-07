package io.github.deripas.workerstand.cluster;

import io.github.deripas.taskgrid.task.AttemptStatus;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.workerstand.load.LoadGenerator;
import io.github.deripas.workerstand.load.ResultRelay;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.Props;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.receptionist.Receptionist;
import org.apache.pekko.actor.typed.receptionist.ServiceKey;
import org.apache.pekko.cluster.typed.Cluster;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * The relay of results over the Pekko cluster: an actor per node, registered with the receptionist, takes the ends of
 * the attempts of the generator of its node; the origin of an attempt is the address of the node that made it.
 */
@Slf4j
public final class ClusterResultRelay implements ResultRelay {
    private static final ServiceKey<Message> KEY = ServiceKey.create(Message.class, "worker-stand-results");

    /**
     * Messages of the relay, from other nodes: serialized with Jackson (application.conf).
     */
    sealed interface Message {
    }

    /**
     * The end of an attempt.
     */
    record Deliver(
        String taskId,
        String kind,
        String partition,
        String status,
        long madeAt
    ) implements Message {
    }

    private record Listing(Map<String, ActorRef<Message>> relays) implements Message {
    }

    private final ActorSystem<?> system;
    private final String origin;
    /**
     * Address of a node -> its relay: the last listing of the receptionist, replaced as a whole, so a send never sees
     * a listing half updated.
     */
    private volatile Map<String, ActorRef<Message>> relays = Map.of();

    public ClusterResultRelay(ActorSystem<?> system) {
        this.system = system;
        this.origin = origin(system);
    }

    /**
     * Starts the relay of this node; {@code receiver} - the generator of this node.
     */
    public void start(Consumer<LoadGenerator.Outcome> receiver) {
        system.systemActorOf(behavior(receiver), "worker-stand-results", Props.empty());
    }

    /**
     * This node as the origin of its attempts.
     */
    public static String origin(ActorSystem<?> system) {
        return Cluster.get(system).selfMember().address().toString();
    }

    @Override
    public void send(String to, LoadGenerator.Outcome outcome) {
        final ActorRef<Message> relay = relays.get(to);
        if (relay == null) {
            log.debug("No relay of {}: the result is dropped, task={}", to, outcome.taskId());
            return;
        }
        relay.tell(new Deliver(outcome.taskId().value(), outcome.kind().value(), outcome.partition(), outcome.status().name(),
            outcome.madeAt()));
    }

    private Behavior<Message> behavior(Consumer<LoadGenerator.Outcome> receiver) {
        return Behaviors.setup(context -> {
            context.getSystem().receptionist().tell(Receptionist.register(KEY, context.getSelf()));
            final ActorRef<Receptionist.Listing> listing = context.messageAdapter(Receptionist.Listing.class, l -> {
                final Map<String, ActorRef<Message>> byNode = new HashMap<>();
                l.getServiceInstances(KEY).forEach(ref -> byNode.put(address(ref, origin), ref));
                return new Listing(Map.copyOf(byNode));
            });
            context.getSystem().receptionist().tell(Receptionist.subscribe(KEY, listing));
            return Behaviors.receive(Message.class)
                .onMessage(Deliver.class, deliver -> {
                    receiver.accept(new LoadGenerator.Outcome(new TaskId(deliver.taskId()), new Kind(deliver.kind()),
                        deliver.partition(), AttemptStatus.valueOf(deliver.status()), deliver.madeAt()));
                    return Behaviors.same();
                })
                .onMessage(Listing.class, l -> {
                    relays = l.relays();
                    return Behaviors.same();
                })
                .build();
        });
    }

    /**
     * The node of an actor: a local one has no host in its path.
     */
    private static String address(ActorRef<?> ref, String self) {
        return ref.path().address().hasGlobalScope()
            ? ref.path().address().toString()
            : self;
    }
}
