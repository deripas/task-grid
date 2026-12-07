package io.github.deripas.taskgrid.worker.remote.port;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.worker.remote.domain.AttemptBounds;

/**
 * Port to the transport of a session: what the node writes to the runner. Implemented by the transport adapter.
 * Methods of one channel are called sequentially, never concurrently; they do not block.
 */
public interface SessionChannel {
    /**
     * Writes an attempt with an inline payload ({@code InlinePayload}) and its bounds for the runner. {@code false} - not
     * written (the stream is closed): the attempt goes to another runner. Another payload is a programming error of the
     * caller: {@link IllegalArgumentException}, nothing written.
     */
    boolean attempt(Attempt attempt, AttemptBounds bounds);

    /**
     * The session is closed by the node (drained, superseded, node stopping): close the stream.
     */
    void close();

    /**
     * The session moves to another node (balance): ask the runner to connect to another node than this one, then
     * close the stream.
     */
    void move();
}
