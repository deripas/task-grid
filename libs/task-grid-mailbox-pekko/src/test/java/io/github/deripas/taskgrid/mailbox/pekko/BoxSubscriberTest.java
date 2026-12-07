package io.github.deripas.taskgrid.mailbox.pekko;

import io.github.deripas.taskgrid.mailbox.Box;
import io.github.deripas.taskgrid.mailbox.Reply;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.task.TaskResult;
import io.github.deripas.taskgrid.task.TaskStatus;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.cluster.sharding.typed.testkit.javadsl.TestEntityRef;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The subscriber against a probe in place of its box.
 */
class BoxSubscriberTest {
    private static final Box BOX = new Box(new ClientId("pagenator"), new ConsumerId("0"));

    private final ActorTestKit testKit = ActorTestKit.create();
    private final TestProbe<BoxEntity.Command> entity = testKit.createTestProbe();
    private final List<String> received = new CopyOnWriteArrayList<>();
    private ActorRef<BoxSubscriber.Message> subscriber;

    @AfterEach
    void stop() {
        testKit.shutdownTestKit();
    }

    /**
     * The stop of the box, a demand in flight and a heartbeat may all find the box without the subscriber: it
     * subscribes again once.
     */
    @Test
    void subscribesAgainOncePerEpoch() {
        start(1);
        entity.expectMessage(new BoxEntity.Demand(subscriber, 1, 1));

        subscriber.tell(new BoxSubscriber.Unknown(1));
        subscriber.tell(new BoxSubscriber.Unknown(1));
        subscriber.tell(new BoxSubscriber.Unknown(1));
        entity.expectMessage(new BoxEntity.Subscribe(subscriber, 2, 1, 10));
        entity.expectNoMessage(Duration.ofMillis(200));

        subscriber.tell(new BoxSubscriber.Unknown(2));
        entity.expectMessage(new BoxEntity.Subscribe(subscriber, 3, 1, 10));
    }

    /**
     * A result sent before the subscriber subscribed again is not in the demand it gave: dropped, the box sends it again.
     */
    @Test
    void dropsResultsOfAnOlderEpoch() {
        start(1);
        entity.expectMessage(new BoxEntity.Demand(subscriber, 1, 1));
        subscriber.tell(new BoxSubscriber.Unknown(1));
        entity.expectMessage(new BoxEntity.Subscribe(subscriber, 2, 1, 10));

        subscriber.tell(new BoxSubscriber.Deliver(reply("a"), 1));
        subscriber.tell(new BoxSubscriber.Deliver(reply("a"), 2));
        entity.expectNoMessage(Duration.ofMillis(200));

        assertEquals(List.of("a"), received);
    }

    /**
     * Never more than requested: a result beyond the demand is not passed on, the subscriber starts over.
     */
    @Test
    void neverPassesOnMoreThanRequested() {
        start(1);
        entity.expectMessage(new BoxEntity.Demand(subscriber, 1, 1));

        subscriber.tell(new BoxSubscriber.Deliver(reply("a"), 1));
        subscriber.tell(new BoxSubscriber.Deliver(reply("b"), 1));
        entity.expectMessage(new BoxEntity.Subscribe(subscriber, 2, 0, 10));

        assertEquals(List.of("a"), received);
    }

    private void start(long request) {
        testKit.spawn(BoxSubscriber.create(TestEntityRef.of(BoxEntity.TYPE_KEY, BOX.key(), entity.ref()), BOX, 10,
            new Flow.Subscriber<>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    subscription.request(request);
                }

                @Override
                public void onNext(Reply item) {
                    received.add(item.id().value());
                }

                @Override
                public void onError(Throwable throwable) {
                }

                @Override
                public void onComplete() {
                }
            }, Duration.ofMinutes(1)));
        final BoxEntity.Subscribe subscribe = entity.expectMessageClass(BoxEntity.Subscribe.class);
        assertEquals(1, subscribe.epoch());
        subscriber = subscribe.subscriber();
    }

    private static Reply reply(String id) {
        return new Reply(new ClientTaskId(id), new TaskResult(new TaskId("work"), TaskStatus.DONE, null, null, Map.of()));
    }
}
