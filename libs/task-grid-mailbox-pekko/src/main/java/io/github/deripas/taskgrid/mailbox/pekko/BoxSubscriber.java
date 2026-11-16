package io.github.deripas.taskgrid.mailbox.pekko;

import io.github.deripas.taskgrid.mailbox.Box;
import io.github.deripas.taskgrid.mailbox.Reply;
import io.github.deripas.taskgrid.mailbox.TooManySubscriptionsException;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;

import java.time.Duration;
import java.util.concurrent.Flow;

/**
 * A subscription of a box on the node of its subscriber: an actor between the {@link Flow.Subscriber} and the
 * {@link BoxEntity} on any node. It passes the demand of the subscriber to the box and the results of the box to the
 * subscriber, on its own thread, one at a time. The box does not persist its subscribers: a heartbeat finds out that
 * the box lost this one (restarted, moved to another node) and subscribes again with the demand not served yet; the
 * box then sends again what is not acknowledged.
 */
final class BoxSubscriber extends AbstractBehavior<BoxSubscriber.Message> {
    /**
     * Messages of the subscriber; those of the box come from other nodes: serialized with Jackson (reference.conf).
     */
    sealed interface Message {
    }

    /**
     * A result of the box.
     */
    record Deliver(Reply reply) implements Message {
    }

    /**
     * The box has as many subscribers as it takes.
     */
    record Refused(int limit) implements Message {
    }

    /**
     * The box does not know this subscriber.
     */
    record Unknown() implements Message {
    }

    /**
     * Demand of the subscriber, from its {@link Flow.Subscription}.
     */
    record Request(long n) implements Message {
    }

    record Cancel() implements Message {
    }

    record Beat() implements Message {
    }

    private final EntityRef<BoxEntity.Command> entity;
    private final Box box;
    private final int prefetch;
    private final Flow.Subscriber<? super Reply> subscriber;
    /**
     * Requested by the subscriber and not delivered yet.
     */
    private long outstanding;

    private BoxSubscriber(
        ActorContext<Message> context,
        EntityRef<BoxEntity.Command> entity,
        Box box,
        int prefetch,
        Flow.Subscriber<? super Reply> subscriber
    ) {
        super(context);
        this.entity = entity;
        this.box = box;
        this.prefetch = prefetch;
        this.subscriber = subscriber;
    }

    static Behavior<Message> create(
        EntityRef<BoxEntity.Command> entity,
        Box box,
        int prefetch,
        Flow.Subscriber<? super Reply> subscriber,
        Duration heartbeat
    ) {
        return Behaviors.setup(context -> Behaviors.withTimers(timers -> {
            timers.startTimerWithFixedDelay(new Beat(), heartbeat);
            entity.tell(new BoxEntity.Subscribe(context.getSelf(), 0, prefetch));
            subscriber.onSubscribe(new Flow.Subscription() {
                @Override
                public void request(long n) {
                    context.getSelf().tell(new Request(n));
                }

                @Override
                public void cancel() {
                    context.getSelf().tell(new Cancel());
                }
            });
            return new BoxSubscriber(context, entity, box, prefetch, subscriber);
        }));
    }

    @Override
    public Receive<Message> createReceive() {
        return newReceiveBuilder()
            .onMessage(Request.class, this::request)
            .onMessage(Deliver.class, deliver -> {
                if (outstanding != Long.MAX_VALUE) {
                    outstanding--;
                }
                subscriber.onNext(deliver.reply());
                return this;
            })
            .onMessage(Unknown.class, unknown -> {
                entity.tell(new BoxEntity.Subscribe(getContext().getSelf(), outstanding, prefetch));
                return this;
            })
            .onMessage(Beat.class, beat -> {
                entity.tell(new BoxEntity.Heartbeat(getContext().getSelf()));
                return this;
            })
            .onMessage(Refused.class, refused -> {
                subscriber.onError(new TooManySubscriptionsException(box, refused.limit()));
                return Behaviors.stopped();
            })
            .onMessage(Cancel.class, cancel -> {
                entity.tell(new BoxEntity.Unsubscribe(getContext().getSelf()));
                return Behaviors.stopped();
            })
            .build();
    }

    private Behavior<Message> request(Request request) {
        if (request.n() <= 0) {
            entity.tell(new BoxEntity.Unsubscribe(getContext().getSelf()));
            subscriber.onError(new IllegalArgumentException("request must be positive: " + request.n()));
            return Behaviors.stopped();
        }
        outstanding = outstanding + request.n() < 0 ? Long.MAX_VALUE : outstanding + request.n();
        entity.tell(new BoxEntity.Demand(getContext().getSelf(), request.n()));
        return this;
    }
}
