package io.github.deripas.taskgrid.mailbox.pekko;

import io.github.deripas.taskgrid.mailbox.Box;
import io.github.deripas.taskgrid.mailbox.Reply;
import io.github.deripas.taskgrid.mailbox.TooManySubscriptionsException;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.actor.CoordinatedShutdown;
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
 * box then sends again what is not acknowledged. Once the node stops (coordinated shutdown) it neither beats nor
 * subscribes again: those messages would wait in the shard region for a box that is handed off, and the region would
 * wait for them up to its shutdown timeout.
 * <p>
 * Each subscribe starts an epoch, carried by every message between the subscriber and the box. Several messages may
 * find the box without this subscriber at once (its stop, a demand in flight, a heartbeat): only an {@link Unknown}
 * of the current epoch subscribes again, the others are late. A result of an older epoch is dropped: it was sent
 * before the subscriber subscribed again, so it is not counted in the demand given to the box, and the box sends it
 * again. Thus the subscriber never gets more than it requested.
 */
@Slf4j
final class BoxSubscriber extends AbstractBehavior<BoxSubscriber.Message> {
    /**
     * Messages of the subscriber; those of the box come from other nodes: serialized with Jackson (reference.conf).
     */
    sealed interface Message {
    }

    /**
     * A result of the box, sent to the subscriber of the epoch.
     */
    record Deliver(
        Reply reply,
        long epoch
    ) implements Message {
    }

    /**
     * The box has as many subscribers as it takes.
     */
    record Refused(
        int limit,
        long epoch
    ) implements Message {
    }

    /**
     * The box does not know this subscriber: a message of the epoch found it without it.
     */
    record Unknown(long epoch) implements Message {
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

    private static final long FIRST_EPOCH = 1;

    private final EntityRef<BoxEntity.Command> entity;
    private final Box box;
    private final int prefetch;
    private final Flow.Subscriber<? super Reply> subscriber;
    /**
     * Requested by the subscriber and not delivered yet.
     */
    private long outstanding;
    /**
     * Of the last subscribe.
     */
    private long epoch = FIRST_EPOCH;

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
            entity.tell(new BoxEntity.Subscribe(context.getSelf(), FIRST_EPOCH, 0, prefetch));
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
            .onMessage(Deliver.class, this::deliver)
            .onMessage(Unknown.class, unknown -> {
                if (unknown.epoch() == epoch && !stopping()) {
                    epoch++;
                    entity.tell(new BoxEntity.Subscribe(getContext().getSelf(), epoch, outstanding, prefetch));
                }
                return this;
            })
            .onMessage(Beat.class, beat -> {
                if (!stopping()) {
                    entity.tell(new BoxEntity.Heartbeat(getContext().getSelf(), epoch));
                }
                return this;
            })
            .onMessage(Refused.class, refused -> {
                if (refused.epoch() != epoch) {
                    return this;
                }
                subscriber.onError(new TooManySubscriptionsException(box, refused.limit()));
                return Behaviors.stopped();
            })
            .onMessage(Cancel.class, cancel -> {
                entity.tell(new BoxEntity.Unsubscribe(getContext().getSelf()));
                return Behaviors.stopped();
            })
            .build();
    }

    /**
     * The node stops: the boxes are handed off, nothing should be sent to them any more.
     */
    private boolean stopping() {
        return CoordinatedShutdown.get(getContext().getSystem()).getShutdownReason().isPresent();
    }

    private Behavior<Message> request(Request request) {
        if (request.n() <= 0) {
            entity.tell(new BoxEntity.Unsubscribe(getContext().getSelf()));
            subscriber.onError(new IllegalArgumentException("request must be positive: " + request.n()));
            return Behaviors.stopped();
        }
        outstanding = outstanding + request.n() < 0 ? Long.MAX_VALUE : outstanding + request.n();
        entity.tell(new BoxEntity.Demand(getContext().getSelf(), epoch, request.n()));
        return this;
    }

    private Behavior<Message> deliver(Deliver deliver) {
        if (deliver.epoch() != epoch) {
            return this;
        }
        if (outstanding == 0) {
            // not expected: the box sends within the demand it was given. Not passed on (Reactive Streams); subscribing
            // again frees what this subscriber holds, so the box sends it again
            log.warn("Result beyond the demand, subscribing again: box={} request={}", box, deliver.reply().id());
            epoch++;
            entity.tell(new BoxEntity.Subscribe(getContext().getSelf(), epoch, outstanding, prefetch));
            return this;
        }
        if (outstanding != Long.MAX_VALUE) {
            outstanding--;
        }
        subscriber.onNext(deliver.reply());
        return this;
    }
}
