package io.github.deripas.crawler.urlmanager.app;

import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.worker.pekko.PekkoRemoteWorker;

/**
 * The task-grid node: the queue in the cluster and the remote worker (the pools of runners in the cluster), connected by
 * {@code Dispatcher}.
 */
record Node(
    TaskQueue queue,
    PekkoRemoteWorker remote
) {
}
