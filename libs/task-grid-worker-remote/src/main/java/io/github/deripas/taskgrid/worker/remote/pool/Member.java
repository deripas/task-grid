package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import lombok.RequiredArgsConstructor;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Runner process (worker id + instance id): its attempts in progress outlive its sessions.
 */
@RequiredArgsConstructor
final class Member {
    final WorkerId workerId;
    final String instanceId;
    /**
     * Task id -> attempt sent to the process, without a result yet.
     */
    final Map<TaskId, Sent> inProgress = new LinkedHashMap<>();
    /**
     * The current session; {@code null} - lost, waits to reconnect.
     */
    Slot session;
    /**
     * The process stops: it opens no new sessions.
     */
    boolean draining;
}
