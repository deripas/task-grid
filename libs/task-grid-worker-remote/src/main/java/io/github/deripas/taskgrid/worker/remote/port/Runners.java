package io.github.deripas.taskgrid.worker.remote.port;

import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.remote.domain.RunnerHello;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;

import java.util.Map;
import java.util.concurrent.CompletionStage;

/**
 * Port for the transport adapter: sessions of runners with this node and their results. The adapter translates
 * the protocol; attempts come back through {@link SessionChannel}. Calls do not block.
 */
public interface Runners {
    /**
     * Opens a session of a runner. A previous session of the same worker id is superseded as the channel; attempts in
     * progress belong to the process and stay, unless its instance id has changed.
     */
    Session connect(RunnerHello hello, SessionChannel channel);

    /**
     * Result of an attempt executed by the runner; may come through any node, also after its session has closed.
     * Completes when the result is taken (a persistent queue - in its journal): the runner may forget it then,
     * otherwise it sends it again.
     */
    CompletionStage<Void> complete(WorkerId workerId, AttemptResult result);

    /**
     * The runner did not call the handler for the attempt (too late after receipt, no free slot); may come through
     * any node. Not a result: the attempt goes to a runner again with the same number, the queue does not see it.
     * {@code meta} - of the attempt, sent back.
     */
    void notStarted(
        WorkerId workerId,
        TaskId taskId,
        int attempt,
        Map<String, String> meta
    );
}
