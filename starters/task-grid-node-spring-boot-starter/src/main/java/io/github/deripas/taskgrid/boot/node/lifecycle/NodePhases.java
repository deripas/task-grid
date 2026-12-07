package io.github.deripas.taskgrid.boot.node.lifecycle;

import lombok.experimental.UtilityClass;
import org.springframework.context.SmartLifecycle;

/**
 * Phases of the node in the lifecycle of the application ({@link SmartLifecycle}): a lower phase starts earlier and
 * stops later. The gRPC server of the node starts first (the attempts of the cluster coming here find its runners),
 * then the node joins the cluster; on stop it leaves the cluster while the runners may still deliver results here.
 * Both are below the web server (graceful shutdown): requests of clients still waiting need the runners.
 */
@UtilityClass
public class NodePhases {
    /**
     * The gRPC server of the node.
     */
    public static final int GRPC_SERVER = SmartLifecycle.DEFAULT_PHASE - 4096;

    /**
     * The node in the Pekko cluster: after the gRPC server. What works on the cluster (a load generator) - above it.
     */
    public static final int CLUSTER = GRPC_SERVER + 1;
}
