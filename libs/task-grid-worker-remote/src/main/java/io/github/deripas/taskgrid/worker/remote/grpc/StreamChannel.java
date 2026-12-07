package io.github.deripas.taskgrid.worker.remote.grpc;

import com.google.protobuf.ByteString;
import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.worker.remote.domain.AttemptBounds;
import io.github.deripas.taskgrid.worker.remote.domain.InlinePayload;
import io.github.deripas.taskgrid.worker.remote.port.SessionChannel;
import io.github.deripas.taskgrid.worker.remote.v1.Move;
import io.github.deripas.taskgrid.worker.remote.v1.NodeMessage;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;

/**
 * Response stream of Connect as a {@link SessionChannel}. The engine writes attempts, the service ends the stream
 * with an error on a protocol violation: writes are serialized here.
 */
@RequiredArgsConstructor
final class StreamChannel implements SessionChannel {
    private final StreamObserver<NodeMessage> out;
    /**
     * Id of this node, told to a runner that moves.
     */
    private final String node;
    private boolean closed;

    /**
     * An attempt without an inline payload is rejected before anything is written: the stream stays usable.
     */
    @Override
    public boolean attempt(Attempt attempt, AttemptBounds bounds) {
        return send(NodeMessage.newBuilder().setAttempt(toProto(attempt, bounds)).build());
    }

    @Override
    public void move() {
        send(NodeMessage.newBuilder().setMove(Move.newBuilder().setNode(node)).build());
        close();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            out.onCompleted();
        } catch (RuntimeException e) {
            // the call is already over
        }
    }

    /**
     * Ends the stream with an error status; later writes are dropped.
     */
    synchronized void fail(Status status) {
        if (closed) {
            return;
        }
        closed = true;
        try {
            out.onError(status.asRuntimeException());
        } catch (RuntimeException e) {
            // the call is already over
        }
    }

    private synchronized boolean send(NodeMessage message) {
        if (closed) {
            return false;
        }
        try {
            out.onNext(message);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * Attempt -> proto: the domain is translated to the protocol here, at the boundary.
     */
    private static io.github.deripas.taskgrid.worker.remote.v1.Attempt toProto(Attempt attempt, AttemptBounds bounds) {
        final Blob.Inline inline = InlinePayload.of(attempt);
        if (inline == null) {
            throw new IllegalArgumentException(InlinePayload.REQUIRED + ": task " + attempt.task().id());
        }
        return io.github.deripas.taskgrid.worker.remote.v1.Attempt.newBuilder()
            .setTaskId(attempt.task().id().value())
            .setNumber(attempt.number())
            .putAllMeta(attempt.task().meta())
            .setPayload(ByteString.copyFrom(inline.bytes()))
            .setStartWithinMs(bounds.startWithinMs())
            .setRunWithinMs(bounds.runWithinMs())
            .build();
    }
}
