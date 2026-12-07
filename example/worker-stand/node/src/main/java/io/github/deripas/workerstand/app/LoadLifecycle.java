package io.github.deripas.workerstand.app;

import io.github.deripas.taskgrid.boot.node.lifecycle.NodePhases;
import io.github.deripas.workerstand.load.LoadGenerator;
import lombok.RequiredArgsConstructor;
import org.springframework.context.SmartLifecycle;

/**
 * The generator starts when the node is up in the cluster and stops first.
 */
@RequiredArgsConstructor
final class LoadLifecycle implements SmartLifecycle {
    private final LoadGenerator generator;
    private volatile boolean running;

    @Override
    public void start() {
        generator.start();
        running = true;
    }

    @Override
    public void stop() {
        generator.close();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * After the cluster (starts after it, stops before it).
     */
    @Override
    public int getPhase() {
        return NodePhases.CLUSTER + 1;
    }
}
