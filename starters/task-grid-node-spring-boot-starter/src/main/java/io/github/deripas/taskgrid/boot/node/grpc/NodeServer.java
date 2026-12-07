package io.github.deripas.taskgrid.boot.node.grpc;

import io.github.deripas.taskgrid.boot.node.config.NodeProperties;
import io.github.deripas.taskgrid.boot.node.lifecycle.NodePhases;
import io.grpc.BindableService;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.SmartLifecycle;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * gRPC server of the task-grid node for the services of the application: runners connect to it
 * ({@code taskgrid.worker.remote.v1.Node}), clients of the gRPC gateway ({@code taskgrid.gateway.v1.TaskGateway}).
 * <p>
 * Starts before the node joins the cluster and stops after it left ({@link NodePhases}): nobody waits for results here
 * by then, so the sessions are cancelled at once; runners reconnect to the next node and keep their attempts.
 * <p>
 * Keepalive: sessions live long and may be quiet. The server pings each connection and closes one that does not
 * answer, so a hung runner (the connection is there, nothing passes) loses its session and its attempts go to other
 * runners once they surely do not run there any more ({@code Fence} of the remote worker); it accepts the pings of
 * runners and clients, which detect a hung node the same way.
 * <p>
 * Connection age: a connection is closed after its {@code max} age (gRPC adds a jitter of +-10%) - a GOAWAY, then
 * its calls have {@code grace} to finish and are cancelled. A client reconnects through the load balancer, which is
 * per connection (a Service of Kubernetes): long subscriptions of the gateway spread over the nodes that came since.
 * A runner reconnects as after a break and keeps its attempts (the same instance id).
 */
@Slf4j
public final class NodeServer implements SmartLifecycle {
    private final NodeProperties.Grpc settings;
    private final List<BindableService> services;
    private volatile Server server;

    /**
     * @param settings port 0 - any free one, see {@link #port()}
     */
    public NodeServer(NodeProperties.Grpc settings, List<BindableService> services) {
        this.settings = settings;
        this.services = List.copyOf(services);
    }

    @Override
    public void start() {
        final NodeProperties.Keepalive keepalive = settings.keepalive();
        final NodeProperties.ConnectionAge age = settings.connectionAge();
        try {
            final ServerBuilder<?> builder = Grpc.newServerBuilderForPort(settings.port(), InsecureServerCredentials.create());
            services.forEach(builder::addService);
            server = builder
                .keepAliveTime(keepalive.time().toNanos(), TimeUnit.NANOSECONDS)
                .keepAliveTimeout(keepalive.timeout().toNanos(), TimeUnit.NANOSECONDS)
                .permitKeepAliveTime(keepalive.permitTime().toNanos(), TimeUnit.NANOSECONDS)
                .permitKeepAliveWithoutCalls(true)
                .maxConnectionAge(age.max().toNanos(), TimeUnit.NANOSECONDS)
                .maxConnectionAgeGrace(age.grace().toNanos(), TimeUnit.NANOSECONDS)
                .build()
                .start();
        } catch (IOException e) {
            throw new UncheckedIOException("gRPC server on port " + settings.port(), e);
        }
        log.info("Node gRPC server started: port={} services={}", server.getPort(),
            services.stream().map(s -> s.bindService().getServiceDescriptor().getName()).toList());
    }

    @Override
    public void stop() {
        final Server running = server;
        if (running == null) {
            return;
        }
        running.shutdownNow();
        try {
            if (!running.awaitTermination(settings.shutdownTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("Node gRPC server did not terminate within {}", settings.shutdownTimeout());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        server = null;
        log.info("Node gRPC server stopped");
    }

    @Override
    public boolean isRunning() {
        return server != null;
    }

    @Override
    public int getPhase() {
        return NodePhases.GRPC_SERVER;
    }

    /**
     * The port it listens on, once started.
     */
    public int port() {
        return server.getPort();
    }
}
