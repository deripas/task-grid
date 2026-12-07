package io.github.deripas.taskgrid.boot.node.autoconfigure;

import io.github.deripas.taskgrid.boot.node.cluster.PekkoCluster;
import io.github.deripas.taskgrid.boot.node.cluster.PekkoConfigContributor;
import io.github.deripas.taskgrid.boot.node.grpc.NodeServer;
import io.github.deripas.taskgrid.boot.node.lifecycle.NodePhases;
import io.github.deripas.taskgrid.boot.node.metrics.PoolMetrics;
import io.github.deripas.taskgrid.worker.remote.port.PoolLoad;
import org.apache.pekko.cluster.MemberStatus;
import org.apache.pekko.cluster.typed.Cluster;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The node in a context: a cluster of one is up once the context has started, the gRPC server listens, settings of the
 * application reach the actor system; a deployment of several nodes without seed nodes does not start.
 */
class NodeAutoConfigurationTest {
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(NodeAutoConfiguration.class))
        .withPropertyValues("task-grid.node.grpc.port=0", "task-grid.node.cluster.port=0", "task-grid.node.cluster.name=node-test");

    @Test
    void nodeIsUpInItsClusterWithItsServer() {
        runner
            .withBean(PekkoConfigContributor.class, () -> () -> Map.of("node-test.contributed", "yes"))
            .run(context -> {
                final PekkoCluster cluster = context.getBean(PekkoCluster.class);
                assertEquals("node-test", cluster.system().name());
                assertEquals(MemberStatus.up(), Cluster.get(cluster.system()).selfMember().status());
                assertEquals("yes", cluster.system().settings().config().getString("node-test.contributed"));
                assertTrue(context.getBean(NodeServer.class).port() > 0);
                assertFalse(context.containsBean("poolMetrics"), "no PoolLoad - no pool metrics");
            });
    }

    @Test
    void poolMetricsOfThePoolLoad() {
        runner
            .withBean(PoolLoad.class, () -> Map::of)
            .run(context -> assertNotNull(context.getBean(PoolMetrics.class)));
    }

    @Test
    void severalNodesWithoutSeedNodesDoNotStart() {
        runner
            .withPropertyValues("task-grid.node.cluster.min-members=3")
            .run(context -> {
                assertNotNull(context.getStartupFailure());
                assertTrue(rootCause(context.getStartupFailure()).getMessage().contains("seed-nodes is empty"),
                    rootCause(context.getStartupFailure()).getMessage());
            });
    }

    @Test
    void serverStartsBeforeTheClusterAndStopsAfterIt() {
        assertTrue(NodePhases.GRPC_SERVER < NodePhases.CLUSTER);
    }

    private static Throwable rootCause(Throwable error) {
        Throwable cause = error;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }
}
