package io.github.deripas.workerstand.app;

import io.github.deripas.taskgrid.boot.node.cluster.PekkoCluster;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.pekko.PekkoRemoteWorker;
import io.github.deripas.taskgrid.worker.remote.grpc.NodeService;
import io.github.deripas.taskgrid.worker.remote.settings.Fence;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import io.github.deripas.workerstand.cluster.ClusterResultRelay;
import io.github.deripas.workerstand.config.WorkerStandProperties;
import io.github.deripas.workerstand.load.LoadGenerator;
import io.github.deripas.workerstand.metrics.LoadMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * The node: the pools of runners ({@link PekkoRemoteWorker}), the gRPC service of the runners and the generator in
 * place of a queue. The actor system of the node, its gRPC server (for the {@code BindableService} beans here) and the
 * pool metrics are of the node starter ({@code task-grid.node.*}). Lifecycle: gRPC server -> cluster -> generator,
 * stopped in reverse.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(WorkerStandProperties.class)
@EnableScheduling
public class WorkerStandConfiguration {
    /**
     * The fence of the pools with the limits of the handler calls by kind. The attempt timeout of the generator must
     * outlast the longest wait and window of an attempt in the pool, as the one of a queue: otherwise two attempts of a
     * partition may run at the same time.
     */
    @Bean
    PekkoRemoteWorker remoteWorker(PekkoCluster cluster, WorkerStandProperties properties) {
        Fence fence = RemoteSettings.DEFAULTS.fence();
        for (Map.Entry<String, Duration> limit : properties.runWithin().entrySet()) {
            fence = fence.withRunWithin(new Kind(limit.getKey()), limit.getValue());
        }
        final RemoteSettings settings = RemoteSettings.DEFAULTS.withFence(fence);
        settings.checkAttemptTimeout(properties.attemptTimeout());
        return PekkoRemoteWorker.start(cluster.system(), settings);
    }

    /**
     * Sessions of the runners on the gRPC server of the node; {@code worker-stand.node-id} names this node to a runner
     * that moves away.
     */
    @Bean
    NodeService nodeService(PekkoRemoteWorker worker, WorkerStandProperties properties) {
        return new NodeService(worker, properties.nodeId());
    }

    @Bean
    LoadMetrics loadMetrics(MeterRegistry registry) {
        return new LoadMetrics(registry);
    }

    /**
     * The generator of this node; results that come here go to the generators of their nodes over the cluster.
     */
    @Bean
    LoadGenerator loadGenerator(
        PekkoCluster cluster,
        PekkoRemoteWorker worker,
        LoadMetrics metrics,
        WorkerStandProperties properties
    ) {
        final List<LoadGenerator.KindLoad> loads = properties.load().entrySet().stream()
            .map(e -> new LoadGenerator.KindLoad(new Kind(e.getKey()), e.getValue().rate(), e.getValue().partitions(),
                e.getValue().affinity()))
            .toList();
        final ClusterResultRelay relay = new ClusterResultRelay(cluster.system());
        final LoadGenerator generator = new LoadGenerator(worker, metrics, relay, properties.nodeId(),
            ClusterResultRelay.origin(cluster.system()), properties.attemptTimeout(), loads, Clock.systemUTC());
        relay.start(generator::receive);
        worker.onComplete(generator);
        return generator;
    }

    @Bean
    LoadLifecycle loadLifecycle(LoadGenerator generator) {
        return new LoadLifecycle(generator);
    }
}
