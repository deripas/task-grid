package io.github.deripas.taskgrid.worker.remote.port;

import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.remote.domain.Load;

import java.util.Map;

/**
 * Load of the pools of runners by kind as this node sees it (see {@link Load}): for the metrics of autoscaling.
 */
public interface PoolLoad {
    /**
     * Kinds this node has seen recently; a kind without anything on this node any more - {@link Load#EMPTY}.
     */
    Map<Kind, Load> load();
}
