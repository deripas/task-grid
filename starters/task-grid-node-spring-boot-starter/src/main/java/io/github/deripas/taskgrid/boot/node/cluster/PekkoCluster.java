package io.github.deripas.taskgrid.boot.node.cluster;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.github.deripas.taskgrid.boot.node.config.NodeProperties;
import io.github.deripas.taskgrid.boot.node.lifecycle.NodePhases;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.actor.Address;
import org.apache.pekko.actor.CoordinatedShutdown;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.javadsl.Adapter;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.JoinSeedNodes;
import org.springframework.context.SmartLifecycle;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The actor system of the node in the Pekko cluster of the nodes. Created with the beans (the libraries start their
 * entities on it), joins the cluster on start - after the gRPC server of the node, so the attempts coming here find
 * its runners - and leaves on stop before the gRPC server: shards move to other nodes while runners may still deliver
 * results here ({@link NodePhases}).
 * <p>
 * The start waits until the node is up in the cluster: with {@code min-members} the cluster starts with all its nodes,
 * and a node that does not get in fails to start instead of taking requests it cannot serve.
 * <p>
 * What does not depend on the deployment (provider {@code cluster}, downing, serialization) is in the
 * {@code application.conf} of the application.
 */
@Slf4j
public final class PekkoCluster implements SmartLifecycle {
    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(30);

    private final ActorSystem<Void> system;
    private final NodeProperties.Cluster settings;
    private volatile boolean running;

    /**
     * @param contributed settings of the application (journal), below the address of the node
     */
    public PekkoCluster(NodeProperties.Cluster settings, Map<String, Object> contributed) {
        this.settings = settings;
        this.system = ActorSystem.create(Behaviors.empty(), settings.name(), config(settings, contributed));
    }

    public ActorSystem<Void> system() {
        return system;
    }

    @Override
    public void start() {
        final List<Address> seeds = settings.seedNodes().isEmpty()
            ? List.of(Cluster.get(system).selfMember().address())
            : settings.seedNodes().stream().map(this::address).toList();
        final CompletableFuture<Void> up = new CompletableFuture<>();
        org.apache.pekko.cluster.Cluster.get(Adapter.toClassic(system)).registerOnMemberUp(() -> up.complete(null));
        system.getWhenTerminated().thenRun(() -> up.completeExceptionally(new IllegalStateException("the actor system terminated")));
        Cluster.get(system).manager().tell(new JoinSeedNodes(seeds));
        running = true;
        log.info("Joining the cluster: self={} seeds={} min-members={}",
            Cluster.get(system).selfMember().address(), seeds, settings.minMembers());
        try {
            up.get(settings.joinTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw notUp("Interrupted while joining the cluster", e);
        } catch (TimeoutException | ExecutionException e) {
            throw notUp("The node is not up in the cluster after " + settings.joinTimeout() + " (min-members "
                + settings.minMembers() + ")", e);
        }
        log.info("Up in the cluster: self={}", Cluster.get(system).selfMember());
    }

    /**
     * Leaves the cluster (shards hand off to other nodes) and terminates the actor system.
     */
    @Override
    public void stop() {
        try {
            CoordinatedShutdown.get(system).runAll(CoordinatedShutdown.unknownReason()).toCompletableFuture()
                .get(SHUTDOWN_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("Cluster shutdown did not complete", e);
        }
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return NodePhases.CLUSTER;
    }

    /**
     * The start fails: Spring does not stop a lifecycle that did not start, and the threads of the actor system would
     * keep the process alive.
     */
    private IllegalStateException notUp(String message, Exception cause) {
        running = false;
        system.terminate();
        return new IllegalStateException(message, cause);
    }

    private Address address(String hostPort) {
        final int colon = hostPort.lastIndexOf(':');
        if (colon < 0) {
            throw new IllegalArgumentException("seed node is not host:port: " + hostPort);
        }
        return new Address("pekko", settings.name(), hostPort.substring(0, colon), Integer.parseInt(hostPort.substring(colon + 1)));
    }

    private static Config config(NodeProperties.Cluster settings, Map<String, Object> contributed) {
        final Map<String, Object> deployment = new HashMap<>(contributed);
        deployment.put("pekko.remote.artery.canonical.hostname", settings.host());
        deployment.put("pekko.remote.artery.canonical.port", settings.port());
        deployment.put("pekko.cluster.min-nr-of-members", settings.minMembers());
        return ConfigFactory.parseMap(deployment).withFallback(ConfigFactory.load());
    }
}
