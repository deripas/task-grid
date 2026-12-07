package io.github.deripas.taskgrid.gateway.amqp;

import io.github.deripas.taskgrid.gateway.InvalidPayloadException;
import io.github.deripas.taskgrid.gateway.TaskCodec;
import io.github.deripas.taskgrid.queue.ResultCallback;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskResult;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

/**
 * {@link Ack#AFTER_SUBMIT}: the request is acknowledged as soon as its task is queued. The reply address is the request
 * itself - client {@value #CLIENT}, consumer - the reply_to queue, id - of the message ({@link #requestId}) - with the
 * correlation id in its tags; the reply is published by the result callback of the queue on the node where the task
 * finished, any node of the cluster. Register it on the queue ({@link TaskQueue#onResult}) before the node takes tasks.
 * A request the queue does not take now (the store is down, the partition is busy) goes back to the broker after a
 * backoff.
 */
@Slf4j
final class AckAfterSubmit extends Requests implements ResultCallback {
    /**
     * Client of the requests of this way: their results are replies to publish.
     */
    static final ClientId CLIENT = new ClientId("amqp-reply-to");
    static final String CORRELATION_ID = "correlation-id";

    private final TaskQueue queue;

    AckAfterSubmit(
        TaskQueue queue,
        TaskCodec codec,
        ReplyPublisher replies,
        Executor executor,
        Backoff backoff
    ) {
        super(codec, replies, executor, backoff);
        this.queue = queue;
    }

    @Override
    void handle(byte[] body, Delivery delivery) {
        executor.execute(() -> process(body, delivery));
    }

    /**
     * The replies to the requests of this way; the reply is made on the executor (it may read blob storage).
     */
    @Override
    public CompletionStage<Void> finished(TaskResult result, List<Request> requests) {
        final List<CompletableFuture<Void>> stages = new ArrayList<>();
        for (Request request : requests) {
            if (CLIENT.equals(request.id().client())) {
                final String correlationId = request.tags().get(CORRELATION_ID);
                final String replyId = correlationId != null ? correlationId : request.id().id().value();
                stages.add(CompletableFuture.supplyAsync(() -> codec.reply(replyId, result), executor)
                    .thenCompose(reply -> replies.publish(request.id().consumer().value(), correlationId, reply))
                    .toCompletableFuture());
            }
        }
        return CompletableFuture.allOf(stages.toArray(CompletableFuture[]::new));
    }

    private void process(byte[] body, Delivery delivery) {
        if (!hasReplyTo(delivery)) {
            delivery.ack();
            return;
        }
        final ClientTaskId id = id(body);
        final Task task;
        try {
            task = codec.task(body);
        } catch (InvalidPayloadException e) {
            log.info("Request refused: correlation_id={} message={}", delivery.correlationId(), e.getMessage());
            send(delivery, codec.refusal(replyId(delivery, id), TaskCodec.Refusal.INVALID, e.getMessage()));
            return;
        }
        final Map<String, String> tags = delivery.correlationId() == null
            ? Map.of()
            : Map.of(CORRELATION_ID, delivery.correlationId());
        try {
            final RequestId request = new RequestId(CLIENT, new ConsumerId(delivery.replyTo()), requestId(id, delivery));
            queue.submit(task, new Request(request, tags)).toCompletableFuture().join();
            acknowledge(delivery);
        } catch (CompletionException e) {
            if (e.getCause() instanceof IllegalArgumentException refused) {
                send(delivery, codec.refusal(replyId(delivery, id), TaskCodec.Refusal.INVALID, refused.getMessage()));
                return;
            }
            requeue(delivery, "Request not queued", e.getCause() == null ? e : e.getCause());
        } catch (RuntimeException e) {
            requeue(delivery, "Request not queued", e);
        }
    }

    /**
     * The id of the request: the hash of its body and its correlation id. A message delivered again (the same
     * correlation id) is the same request and changes nothing; the same body sent again by the client under a new
     * correlation id is another request - it joins the task if it is still queued and gets its own reply.
     *
     * @param hash of the body
     */
    static ClientTaskId requestId(ClientTaskId hash, Delivery delivery) {
        return delivery.correlationId() == null
            ? hash
            : new ClientTaskId(hash.value() + "/" + delivery.correlationId());
    }
}
