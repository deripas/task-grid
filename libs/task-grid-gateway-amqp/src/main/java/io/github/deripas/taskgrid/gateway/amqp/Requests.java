package io.github.deripas.taskgrid.gateway.amqp;

import io.github.deripas.taskgrid.gateway.TaskCodec;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.ClientTaskId;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * A way of handling the request messages ({@link Ack}): {@link AckAfterReply}, {@link AckAfterSubmit}. Common to both:
 * the id of a request is the hash of its message - a message delivered again is the same request; a request without
 * reply_to is acknowledged and dropped; a payload the application does not accept is refused; a request that failed
 * goes back to the broker after a {@link Backoff}.
 */
@Slf4j
abstract class Requests {
    protected final TaskCodec codec;
    protected final ReplyPublisher replies;
    protected final Executor executor;
    private final Backoff backoff;

    /**
     * @param executor the requests are handled and the replies made on it: virtual threads
     */
    protected Requests(
        TaskCodec codec,
        ReplyPublisher replies,
        Executor executor,
        Backoff backoff
    ) {
        this.codec = codec;
        this.replies = replies;
        this.executor = executor;
        this.backoff = backoff;
    }

    /**
     * Returns at once: the request is handled on threads of the implementation.
     */
    abstract void handle(byte[] body, Delivery delivery);

    static ClientTaskId id(byte[] body) {
        return new ClientTaskId(Blob.of(body).hash());
    }

    static boolean hasReplyTo(Delivery delivery) {
        if (delivery.replyTo() != null && !delivery.replyTo().isBlank()) {
            return true;
        }
        log.warn("Request without reply_to dropped: correlation_id={}", delivery.correlationId());
        return false;
    }

    /**
     * The id of the request in its replies: its correlation id, else the hash of the message.
     */
    static String replyId(Delivery delivery, ClientTaskId id) {
        return delivery.correlationId() != null
            ? delivery.correlationId()
            : id.value();
    }

    /**
     * Acknowledges the request when the broker has confirmed the reply, otherwise puts it back.
     */
    protected void send(Delivery delivery, byte[] reply) {
        replies.publish(delivery.replyTo(), delivery.correlationId(), reply).whenComplete((ignored, error) -> {
            if (error == null) {
                acknowledge(delivery);
            } else {
                requeue(delivery, "Reply not confirmed", error);
            }
        });
    }

    /**
     * The request is handled: acknowledged, the backoff starts over.
     */
    protected void acknowledge(Delivery delivery) {
        backoff.succeeded();
        delivery.ack();
    }

    /**
     * The request failed: it goes back to the broker after the backoff, without holding a thread meanwhile.
     */
    protected void requeue(
        Delivery delivery,
        String what,
        Throwable error
    ) {
        final Duration delay = backoff.failed();
        log.warn("{}, the request goes back to the queue in {}: correlation_id={} error={}",
            what, delay, delivery.correlationId(), error.toString());
        CompletableFuture.delayedExecutor(delay.toMillis(), TimeUnit.MILLISECONDS, executor).execute(delivery::requeue);
    }
}
