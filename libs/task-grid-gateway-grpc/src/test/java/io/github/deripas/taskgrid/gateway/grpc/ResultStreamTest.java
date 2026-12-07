package io.github.deripas.taskgrid.gateway.grpc;

import io.github.deripas.taskgrid.gateway.TaskCodec;
import io.github.deripas.taskgrid.gateway.grpc.v1.Result;
import io.github.deripas.taskgrid.mailbox.Box;
import io.github.deripas.taskgrid.mailbox.Reply;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.task.TaskResult;
import io.github.deripas.taskgrid.task.TaskStatus;
import io.grpc.stub.ServerCallStreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Flow;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ResultStreamTest {
    private static final Box BOX = new Box(new ClientId("pagenator"), new ConsumerId("0"));

    private final ExecutorService executor = Executors.newFixedThreadPool(4);
    private final FakeStream stream = new FakeStream();
    private final AtomicLong requested = new AtomicLong();
    private final ResultStream results = new ResultStream(BOX, stream, new SlowCodec(), executor);

    @AfterEach
    void stop() {
        executor.shutdownNow();
    }

    /**
     * Replies are made on the executor, one at a time: they go out in the order they came, also more than requested.
     */
    @Test
    void sendsRepliesInTheirOrder() throws InterruptedException {
        stream.ready = true;
        results.onSubscribe(subscription());
        final List<String> ids = IntStream.range(0, 50).mapToObj(String::valueOf).toList();
        ids.forEach(id -> results.onNext(reply(id)));

        executor.shutdown();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        assertEquals(ids, stream.sent.stream().map(Result::getId).toList());
    }

    /**
     * The next reply is requested once the previous one is sent and the stream is ready.
     */
    @Test
    void requestsTheNextReplyWhenTheStreamIsReady() throws InterruptedException {
        results.onSubscribe(subscription());
        assertEquals(1, requested.get());
        results.onNext(reply("a"));

        executor.shutdown();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        assertEquals(1, stream.sent.size());
        assertEquals(1, requested.get(), "the stream is not ready");

        stream.ready = true;
        stream.onReady.run();
        assertEquals(2, requested.get());
        stream.onReady.run();
        assertEquals(2, requested.get(), "one at a time");
    }

    private Flow.Subscription subscription() {
        return new Flow.Subscription() {
            @Override
            public void request(long n) {
                requested.addAndGet(n);
            }

            @Override
            public void cancel() {
            }
        };
    }

    private static Reply reply(String id) {
        return new Reply(new ClientTaskId(id), new TaskResult(new TaskId("work"), TaskStatus.DONE, null, null, Map.of()));
    }

    /**
     * Takes a random while to make a reply: replies made concurrently would finish out of order.
     */
    private static final class SlowCodec implements TaskCodec {
        @Override
        public Task task(byte[] payload) {
            throw new UnsupportedOperationException();
        }

        @Override
        public byte[] reply(String id, TaskResult result) {
            try {
                Thread.sleep(ThreadLocalRandom.current().nextInt(3));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return id.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public byte[] refusal(
            String id,
            Refusal refusal,
            String message
        ) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class FakeStream extends ServerCallStreamObserver<Result> {
        private final List<Result> sent = new CopyOnWriteArrayList<>();
        private volatile boolean ready;
        private volatile Runnable onReady;

        @Override
        public boolean isReady() {
            return ready;
        }

        @Override
        public void setOnReadyHandler(Runnable onReadyHandler) {
            this.onReady = onReadyHandler;
        }

        @Override
        public void onNext(Result value) {
            sent.add(value);
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public void setOnCancelHandler(Runnable onCancelHandler) {
        }

        @Override
        public void setCompression(String compression) {
        }

        @Override
        public void disableAutoInboundFlowControl() {
        }

        @Override
        public void request(int count) {
        }

        @Override
        public void setMessageCompression(boolean enable) {
        }

        @Override
        public void onError(Throwable t) {
        }

        @Override
        public void onCompleted() {
        }
    }
}
