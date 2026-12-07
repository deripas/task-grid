package io.github.deripas.taskgrid.boot.node.autoconfigure;

import io.github.deripas.taskgrid.boot.node.cluster.PekkoCluster;
import io.github.deripas.taskgrid.boot.node.cluster.PekkoConfigContributor;
import io.github.deripas.taskgrid.boot.node.config.NodeProperties;
import io.github.deripas.taskgrid.boot.node.grpc.NodeServer;
import io.github.deripas.taskgrid.boot.node.metrics.PoolMetrics;
import io.github.deripas.taskgrid.worker.remote.port.PoolLoad;
import io.grpc.BindableService;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

/**
 * The infrastructure of a task-grid node ({@code task-grid.node.*}): the actor system of the Pekko cluster
 * ({@link PekkoCluster}), the gRPC server of the node for every {@link BindableService} bean of the application
 * ({@link NodeServer}), the load of the worker pools as metrics when the application has Micrometer and one
 * {@link PoolLoad} bean ({@link PoolMetrics}). The application builds the libraries of task-grid on the actor system
 * and gives its gRPC services as beans.
 */
@AutoConfiguration
@EnableConfigurationProperties(NodeProperties.class)
public class NodeAutoConfiguration {
    /**
     * @param contributors settings of the actor system from the application (a journal)
     */
    @Bean
    @ConditionalOnMissingBean
    PekkoCluster pekkoCluster(NodeProperties properties, ObjectProvider<PekkoConfigContributor> contributors) {
        final Map<String, Object> config = new HashMap<>();
        contributors.orderedStream().forEach(c -> config.putAll(c.config()));
        return new PekkoCluster(properties.cluster(), config);
    }

    @Bean
    @ConditionalOnMissingBean
    NodeServer nodeServer(NodeProperties properties, ObjectProvider<BindableService> services) {
        return new NodeServer(properties.grpc(), services.orderedStream().toList());
    }

    /**
     * Separate: {@link PoolMetrics} is a Micrometer type, loaded only when Micrometer is there.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry.class)
    static class Metrics {
        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnSingleCandidate(PoolLoad.class)
        PoolMetrics poolMetrics(PoolLoad load) {
            return new PoolMetrics(load);
        }
    }
}
