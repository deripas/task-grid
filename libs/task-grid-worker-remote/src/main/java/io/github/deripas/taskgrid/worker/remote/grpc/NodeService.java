package io.github.deripas.taskgrid.worker.remote.grpc;

import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.AttemptStatus;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.remote.domain.RunnerHello;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.port.Runners;
import io.github.deripas.taskgrid.worker.remote.port.Session;
import io.github.deripas.taskgrid.worker.remote.v1.BlobRef;
import io.github.deripas.taskgrid.worker.remote.v1.CompleteRequest;
import io.github.deripas.taskgrid.worker.remote.v1.CompleteResponse;
import io.github.deripas.taskgrid.worker.remote.v1.Hello;
import io.github.deripas.taskgrid.worker.remote.v1.NodeGrpc;
import io.github.deripas.taskgrid.worker.remote.v1.NodeMessage;
import io.github.deripas.taskgrid.worker.remote.v1.RunnerMessage;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * gRPC service {@code taskgrid.worker.remote.v1.Node}: translates the protocol to {@link Runners} and back.
 * Register it in the gRPC server of the application.
 * <p>
 * A runner that moves away from this node ({@code Hello.avoid_node} is the id of this node) gets {@code Move} and the
 * end of the stream, without a session: it tries another node.
 */
@Slf4j
@RequiredArgsConstructor
public final class NodeService extends NodeGrpc.NodeImplBase {
    private final Runners runners;
    /**
     * Id of this node among the nodes of the cluster: told in {@code Move}, compared with {@code Hello.avoid_node}.
     */
    private final String node;

    @Override
    public StreamObserver<RunnerMessage> connect(StreamObserver<NodeMessage> responses) {
        final Inbound inbound = new Inbound(new StreamChannel(responses, node));
        // after the half-close (drain) the end of the call is seen only here
        ((ServerCallStreamObserver<NodeMessage>) responses).setOnCancelHandler(inbound::cancelled);
        return inbound;
    }

    @Override
    public void complete(CompleteRequest request, StreamObserver<CompleteResponse> responses) {
        final boolean notStarted = request.getStatus() == io.github.deripas.taskgrid.worker.remote.v1.Status.NOT_STARTED;
        final AttemptStatus status = toDomain(request.getStatus());
        if ((status == null && !notStarted) || request.getWorkerId().isBlank() || request.getTaskId().isBlank()
            || request.getAttempt() < 1) {
            responses.onError(Status.INVALID_ARGUMENT
                .withDescription("worker_id, task_id, attempt >= 1 and status are required")
                .asRuntimeException());
            return;
        }
        if (notStarted) {
            // not a result: the attempt goes to a runner again, the queue does not see it
            runners.notStarted(new WorkerId(request.getWorkerId()), new TaskId(request.getTaskId()), request.getAttempt(),
                request.getMetaMap());
            responses.onNext(CompleteResponse.getDefaultInstance());
            responses.onCompleted();
            return;
        }
        if (request.hasBlob() && !valid(request.getBlob())) {
            responses.onError(Status.INVALID_ARGUMENT
                .withDescription("blob: location, size >= 0 and sha256 are required")
                .asRuntimeException());
            return;
        }
        // OK only once the result is taken (in the journal of a persistent queue): otherwise the runner sends it again
        runners.complete(new WorkerId(request.getWorkerId()), toDomain(request, status)).whenComplete((ignored, error) -> {
            if (error == null) {
                responses.onNext(CompleteResponse.getDefaultInstance());
                responses.onCompleted();
            } else {
                responses.onError(Status.UNAVAILABLE.withDescription("result not taken: " + error).asRuntimeException());
            }
        });
    }

    /**
     * CompleteRequest -> AttemptResult: the protocol is translated to the domain here, at the boundary.
     */
    private static AttemptResult toDomain(CompleteRequest request, AttemptStatus status) {
        final Blob body = status == AttemptStatus.DONE
            ? toDomain(request)
            : null;
        final String error = status == AttemptStatus.DONE
            ? null
            : request.getError();
        return new AttemptResult(new TaskId(request.getTaskId()), request.getAttempt(), request.getMetaMap(), status, body, error);
    }

    /**
     * Inline body, or the reference to it in blob storage; no result at all - an empty body.
     */
    private static Blob toDomain(CompleteRequest request) {
        if (!request.hasBlob()) {
            return Blob.of(request.getBody().toByteArray());
        }
        final BlobRef ref = request.getBlob();
        final String encoding = ref.getEncoding().isEmpty()
            ? null
            : ref.getEncoding();
        return new Blob.Ref(ref.getLocation(), ref.getSize(), ref.getSha256(), encoding);
    }

    private static boolean valid(BlobRef ref) {
        return !ref.getLocation().isBlank() && ref.getSize() >= 0 && !ref.getSha256().isBlank();
    }

    /**
     * {@code null} - not set, not a result ({@code NOT_STARTED}) or unknown to this version of the protocol.
     */
    private static AttemptStatus toDomain(io.github.deripas.taskgrid.worker.remote.v1.Status status) {
        return switch (status) {
            case DONE -> AttemptStatus.DONE;
            case FAILED -> AttemptStatus.FAILED;
            case RETRY -> AttemptStatus.RETRY;
            case NOT_STARTED, STATUS_UNSPECIFIED, UNRECOGNIZED -> null;
        };
    }

    /**
     * Messages of one Connect stream from the runner; gRPC delivers them and the cancellation one at a time.
     */
    @RequiredArgsConstructor
    private final class Inbound implements StreamObserver<RunnerMessage> {
        private final StreamChannel channel;
        private Session session;
        /**
         * The runner is sent away (it avoids this node): the rest of the stream is ignored.
         */
        private boolean refused;

        @Override
        public void onNext(RunnerMessage message) {
            if (refused) {
                return;
            }
            switch (message.getMsgCase()) {
                case HELLO -> hello(message.getHello());
                case CREDIT -> {
                    if (session == null) {
                        violation("hello must be the first message");
                    } else if (message.getCredit().getLimit() < 0) {
                        violation("credit: limit must be >= 0");
                    } else {
                        session.credit(message.getCredit().getLimit());
                    }
                }
                case MSG_NOT_SET -> violation("empty message");
            }
        }

        @Override
        public void onError(Throwable error) {
            if (session != null) {
                session.closed("stream failed: " + Status.fromThrowable(error));
            }
        }

        /**
         * Half-close: the runner drains; the node ends the stream after the results of the attempts in progress.
         */
        @Override
        public void onCompleted() {
            if (refused) {
                return;
            }
            if (session != null) {
                session.drain();
            } else {
                channel.close();
            }
        }

        void cancelled() {
            if (session != null) {
                session.closed("stream cancelled: the runner is gone or the connection is lost (keepalive)");
            }
        }

        private void hello(Hello hello) {
            if (session != null) {
                violation("repeated hello");
            } else if (hello.getWorkerId().isBlank() || hello.getInstanceId().isBlank() || hello.getKind().isBlank()
                || hello.getCapacity() < 1 || hello.getCapacity() > RunnerHello.MAX_CAPACITY) {
                violation("worker_id, instance_id, kind and capacity 1.." + RunnerHello.MAX_CAPACITY + " are required");
            } else if (hello.getAvoidNode().equals(node)) {
                refused = true;
                channel.move();
            } else {
                final RunnerHello runner = new RunnerHello(new WorkerId(hello.getWorkerId()), hello.getInstanceId(),
                    new Kind(hello.getKind()), hello.getCapacity());
                session = runners.connect(runner, channel);
            }
        }

        private void violation(String description) {
            log.warn("Protocol violation, closing the session: {}", description);
            channel.fail(Status.INVALID_ARGUMENT.withDescription(description));
            if (session != null) {
                session.closed("protocol violation: " + description);
            }
        }
    }
}
