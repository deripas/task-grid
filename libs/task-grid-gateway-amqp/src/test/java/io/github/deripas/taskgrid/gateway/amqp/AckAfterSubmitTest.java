package io.github.deripas.taskgrid.gateway.amqp;

import io.github.deripas.taskgrid.gateway.amqp.Fakes.FakeDelivery;
import io.github.deripas.taskgrid.gateway.amqp.Fakes.FakeReplies;
import io.github.deripas.taskgrid.gateway.amqp.Fakes.Node;
import io.github.deripas.taskgrid.queue.ReadyCallback;
import io.github.deripas.taskgrid.queue.ResultCallback;
import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static io.github.deripas.taskgrid.gateway.amqp.Fakes.word;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AckAfterSubmitTest {
    private final Node node = new Node();
    private final FakeReplies replies = new FakeReplies();
    private final AckAfterSubmit requests = new AckAfterSubmit(node.queue, node.codec, replies, node.executor, Fakes.backoff());

    AckAfterSubmitTest() {
        node.queue.onResult(requests);
    }

    @AfterEach
    void stop() {
        node.close();
    }

    @Test
    void requestIsAcknowledgedOnceQueuedAndTheResultRepliedToItsAddress() throws Exception {
        final FakeDelivery delivery = new FakeDelivery("client.replies", "c-1");
        requests.handle(word("hold"), delivery);

        assertTrue(delivery.acked());
        assertNull(replies.none(), "the result is not there yet");
        node.release.countDown();
        assertEquals(new FakeReplies.Sent("client.replies", "c-1", "c-1:done:hold"), replies.next());
    }

    /**
     * The reply goes to every request of the task: to the address of each.
     */
    @Test
    void requestsOfTheSamePayloadAreRepliedEach() throws Exception {
        requests.handle(word("hold"), new FakeDelivery("one.replies", "c-1"));
        requests.handle(word("hold"), new FakeDelivery("two.replies", "c-2"));
        Thread.sleep(200);
        node.release.countDown();

        final FakeReplies.Sent first = replies.next();
        final FakeReplies.Sent second = replies.next();
        assertEquals(Set.of("one.replies", "two.replies"), Set.of(first.replyTo(), second.replyTo()));
        assertEquals(1, node.calls.get());
    }

    /**
     * The same body sent again by the client under a new correlation id (its retry) is another request: it gets its
     * own reply; the same message delivered again by the broker is the same request.
     */
    @Test
    void retryUnderANewCorrelationIdGetsItsOwnReply() throws Exception {
        requests.handle(word("hold"), new FakeDelivery("client.replies", "c-1"));
        requests.handle(word("hold"), new FakeDelivery("client.replies", "c-1"));
        requests.handle(word("hold"), new FakeDelivery("client.replies", "c-2"));
        Thread.sleep(200);
        node.release.countDown();

        assertEquals(Set.of("c-1:done:hold", "c-2:done:hold"), Set.of(replies.next().body(), replies.next().body()));
        assertNull(replies.none(), "the message delivered again is not replied twice");
        assertEquals(1, node.calls.get());
    }

    /**
     * The queue does not take requests (the store is down): each goes back to the broker after a delay that grows
     * with the failures in a row - not at once, which would make a redelivery loop.
     */
    @Test
    void requestTheQueueDoesNotTakeGoesBackAfterABackoff() throws Exception {
        final AckAfterSubmit failing = new AckAfterSubmit(new FailingQueue(), node.codec, replies, node.executor,
            new Backoff(Duration.ofMillis(200), Duration.ofMillis(300)));

        for (long expected : new long[]{200, 300, 300}) {
            final FakeDelivery delivery = new FakeDelivery("client.replies", "c-1");
            final long start = System.nanoTime();
            failing.handle(word("page"), delivery);
            assertTrue(delivery.requeued());
            final long waited = TimeUnit.NANOSECONDS.toMillis(delivery.requeuedAt - start);
            assertTrue(waited >= expected, "requeued after " + waited + " ms, expected " + expected);
        }
    }

    @Test
    void resultsOfOtherWaysAreNotReplied() throws Exception {
        final RequestId other = new RequestId(new ClientId("pagenator"), new ConsumerId("0"), new ClientTaskId("r1"));
        node.gateway.submit(other, node.codec.task(word("page"))).toCompletableFuture().join();

        assertNull(replies.none());
    }

    @Test
    void invalidPayloadIsRefusedAndAcknowledgedAfterTheConfirm() throws Exception {
        replies.confirm = new CompletableFuture<>();
        final FakeDelivery delivery = new FakeDelivery("client.replies", "c-1");
        requests.handle(word(""), delivery);

        assertEquals("c-1:INVALID", replies.next().body());
        assertFalse(delivery.acked.getCount() == 0);
        replies.confirm.complete(null);
        assertTrue(delivery.acked());
    }

    @Test
    void requestWithoutReplyToIsAcknowledgedAndDropped() throws Exception {
        final FakeDelivery delivery = new FakeDelivery(" ", "c-1");
        requests.handle(word("page"), delivery);

        assertTrue(delivery.acked());
        assertEquals(0, node.calls.get());
        assertNull(replies.none());
    }

    /**
     * A queue that takes nothing.
     */
    private static final class FailingQueue implements TaskQueue {
        @Override
        public CompletionStage<Void> submit(Task task, Request request) {
            return CompletableFuture.failedFuture(new IllegalStateException("journal is down"));
        }

        @Override
        public CompletionStage<Void> complete(AttemptResult result) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onReady(ReadyCallback callback) {
        }

        @Override
        public void onResult(ResultCallback callback) {
        }
    }
}
