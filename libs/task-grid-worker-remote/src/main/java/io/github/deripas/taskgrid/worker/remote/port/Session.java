package io.github.deripas.taskgrid.worker.remote.port;

/**
 * Session of a runner as seen by the transport adapter: what the runner tells the node. Calls do not block.
 */
public interface Session {
    /**
     * The node may send attempts with session numbers up to {@code limit}; absolute, never lower than before.
     */
    void credit(long limit);

    /**
     * The runner stops (end of its side of the stream): no more attempts are sent to it; the session ends once
     * the results of its attempts in progress have come.
     */
    void drain();

    /**
     * The transport is broken on the runner side (cancellation, error, protocol violation): the session ends now;
     * its attempts in progress wait for the runner to reconnect, at most until they surely do not run any more
     * (the fence of the settings), then go to the queue as RETRY.
     */
    void closed(String reason);
}
