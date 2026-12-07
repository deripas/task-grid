package io.github.deripas.taskgrid.boot.node.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Defaults of the node; a cluster of several nodes needs seed nodes: without them each replica would form a cluster of
 * its own (on one journal).
 */
class NodePropertiesTest {
    @Test
    void defaults() {
        final NodeProperties properties = bind(Map.of());

        assertEquals(9090, properties.grpc().port());
        assertEquals(Duration.ofSeconds(10), properties.grpc().keepalive().time());
        assertEquals(Duration.ofMinutes(30), properties.grpc().connectionAge().max());
        assertEquals(1, properties.cluster().minMembers());
        assertEquals(List.of(), properties.cluster().seedNodes());
    }

    @Test
    void emptySeedNodesOfAnEnvironmentVariableAreNone() {
        final NodeProperties properties = bind(Map.of("task-grid.node.cluster.seed-nodes", ""));

        assertEquals(List.of(), properties.cluster().seedNodes());
    }

    @Test
    void severalMembersWithSeedNodes() {
        final NodeProperties properties = bind(Map.of(
            "task-grid.node.cluster.seed-nodes", "node-1:25520,node-2:25520",
            "task-grid.node.cluster.min-members", "2"));

        assertEquals(List.of("node-1:25520", "node-2:25520"), properties.cluster().seedNodes());
    }

    @Test
    void severalMembersWithoutSeedNodesFail() {
        final BindException error = assertThrows(BindException.class, () -> bind(Map.of(
            "task-grid.node.cluster.seed-nodes", "",
            "task-grid.node.cluster.min-members", "3")));

        assertInstanceOf(IllegalArgumentException.class, rootCause(error));
    }

    @Test
    void noMembersFail() {
        assertThrows(BindException.class, () -> bind(Map.of("task-grid.node.cluster.min-members", "0")));
    }

    private static NodeProperties bind(Map<String, String> values) {
        return new Binder(new MapConfigurationPropertySource(values)).bindOrCreate("task-grid.node", NodeProperties.class);
    }

    private static Throwable rootCause(Throwable error) {
        Throwable cause = error;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }
}
