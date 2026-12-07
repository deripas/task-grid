package io.github.deripas.taskgrid.mailbox.memory;

import io.github.deripas.taskgrid.mailbox.Box;
import io.github.deripas.taskgrid.mailbox.Mailbox;
import io.github.deripas.taskgrid.mailbox.MailboxSettings;
import io.github.deripas.taskgrid.mailbox.Reply;
import io.github.deripas.taskgrid.mailbox.Reservation;
import io.github.deripas.taskgrid.mailbox.TooManySubscriptionsException;
import io.github.deripas.taskgrid.mailbox.box.BoxState;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.TaskResult;

import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Mailboxes of a single node, in memory: a consumer reaches its box only on this node, and the boxes are lost when
 * the process stops. Each box is a {@link BoxState}, its changes applied at once. Expired requests are evicted on the
 * next call, without a background thread; an empty box without a subscription is forgotten.
 * <p>
 * Results are handed to the subscriptions under the lock, into a queue of each; signals of a subscription come out of
 * the lock from the thread that caused them (a put, an ack, a request, the end of another subscription), one at a time.
 */
public final class MemoryMailbox implements Mailbox {
    private final Object lock = new Object();
    private final MailboxSettings settings;
    private final Clock clock;
    private final Map<Box, BoxState<Subscription>> boxes = new HashMap<>();
    /**
     * Expiries of the requests of all boxes in the order of their last change, which is also the order of expiry.
     */
    private final LinkedHashMap<RequestId, Long> expiries = new LinkedHashMap<>();

    public MemoryMailbox(MailboxSettings settings, Clock clock) {
        this.settings = settings;
        this.clock = clock;
    }

    @Override
    public CompletionStage<Reservation> reserve(RequestId request) {
        final Box box = Box.of(request);
        final Set<Subscription> touched = new LinkedHashSet<>();
        final Reservation reservation;
        synchronized (lock) {
            final long now = clock.millis();
            evictExpired(now, touched);
            final BoxState<Subscription> state = boxes.get(box);
            reservation = state == null
                ? Reservation.NEW
                : state.reserve(request.id(), now);
            if (reservation == Reservation.NEW || reservation == Reservation.PENDING) {
                final long expiresAt = expiry(request, now);
                boxes.computeIfAbsent(box, b -> new BoxState<>(settings)).reserved(request.id(), expiresAt);
            }
        }
        drainAll(touched);
        return CompletableFuture.completedFuture(reservation);
    }

    @Override
    public CompletionStage<Void> release(RequestId request) {
        final Box box = Box.of(request);
        final Set<Subscription> touched = new LinkedHashSet<>();
        synchronized (lock) {
            evictExpired(clock.millis(), touched);
            final BoxState<Subscription> state = boxes.get(box);
            if (state != null && state.releasable(request.id())) {
                state.released(request.id());
                expiries.remove(request);
                forgetIfIdle(box, state);
            }
        }
        drainAll(touched);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> put(RequestId request, TaskResult result) {
        final Box box = Box.of(request);
        final Set<Subscription> touched = new LinkedHashSet<>();
        synchronized (lock) {
            final long now = clock.millis();
            evictExpired(now, touched);
            final BoxState<Subscription> state = boxes.computeIfAbsent(box, b -> new BoxState<>(settings));
            state.stored(request.id(), result, expiry(request, now));
            deliver(state, now, touched);
        }
        drainAll(touched);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void subscribe(
        Box box,
        int prefetch,
        Flow.Subscriber<? super Reply> subscriber
    ) {
        if (prefetch < 1) {
            throw new IllegalArgumentException("prefetch must be >= 1: " + prefetch);
        }
        final Subscription subscription = new Subscription(box, subscriber);
        final Set<Subscription> touched = new LinkedHashSet<>();
        synchronized (lock) {
            evictExpired(clock.millis(), touched);
            final BoxState<Subscription> state = boxes.computeIfAbsent(box, b -> new BoxState<>(settings));
            if (!state.subscribe(subscription, prefetch, 0)) {
                subscription.error = new TooManySubscriptionsException(box, settings.subscriptions());
                forgetIfIdle(box, state);
            }
        }
        drainAll(touched);
        subscriber.onSubscribe(subscription);
        subscription.start();
    }

    @Override
    public CompletionStage<Void> ack(Box box, Collection<ClientTaskId> ids) {
        final Set<Subscription> touched = new LinkedHashSet<>();
        synchronized (lock) {
            final long now = clock.millis();
            evictExpired(now, touched);
            final BoxState<Subscription> state = boxes.get(box);
            if (state != null) {
                final List<ClientTaskId> acked = state.acknowledgeable(ids);
                state.removed(acked);
                acked.forEach(id -> expiries.remove(box.request(id)));
                deliver(state, now, touched);
                forgetIfIdle(box, state);
            }
        }
        drainAll(touched);
        return CompletableFuture.completedFuture(null);
    }

    /**
     * The request changed now: its expiry goes to the end of the order of all requests.
     */
    private long expiry(RequestId request, long now) {
        final long expiresAt = now + settings.ttl().toMillis();
        expiries.remove(request);
        expiries.put(request, expiresAt);
        return expiresAt;
    }

    /**
     * Drops the expired requests; the boxes whose subscriptions held some of them hand out the next results.
     */
    private void evictExpired(long now, Set<Subscription> touched) {
        final Map<Box, BoxState<Subscription>> changed = new LinkedHashMap<>();
        final Iterator<Map.Entry<RequestId, Long>> it = expiries.entrySet().iterator();
        while (it.hasNext()) {
            final Map.Entry<RequestId, Long> next = it.next();
            if (next.getValue() > now) {
                break;
            }
            it.remove();
            final RequestId request = next.getKey();
            final Box box = Box.of(request);
            final BoxState<Subscription> state = boxes.get(box);
            state.removed(List.of(request.id()));
            changed.put(box, state);
        }
        changed.forEach((box, state) -> {
            deliver(state, now, touched);
            forgetIfIdle(box, state);
        });
    }

    private void forgetIfIdle(Box box, BoxState<Subscription> state) {
        if (state.isEmpty() && !state.hasSubscriptions()) {
            boxes.remove(box);
        }
    }

    /**
     * Hands the free results of the box to its subscriptions. Under the lock.
     */
    private static void deliver(
        BoxState<Subscription> state,
        long now,
        Set<Subscription> touched
    ) {
        for (BoxState.Delivery<Subscription> delivery : state.deliver(now)) {
            delivery.subscription().pending.add(delivery.reply());
            touched.add(delivery.subscription());
        }
    }

    private static void drainAll(Collection<Subscription> touched) {
        touched.forEach(Subscription::drain);
    }

    /**
     * Sends the replies handed to it; its demand, prefetch and held results are in the {@link BoxState} of its box,
     * guarded by the lock of the mailbox. Signals go out of the lock, one drain at a time ({@code wip}).
     */
    private final class Subscription implements Flow.Subscription {
        private final Box box;
        private final Flow.Subscriber<? super Reply> subscriber;
        private final AtomicInteger wip = new AtomicInteger();
        /**
         * Handed to this subscription and not sent yet.
         */
        private final ArrayDeque<Reply> pending = new ArrayDeque<>();
        private Throwable error;
        private boolean terminated;
        private volatile boolean started;

        private Subscription(Box box, Flow.Subscriber<? super Reply> subscriber) {
            this.box = box;
            this.subscriber = subscriber;
        }

        @Override
        public void request(long n) {
            final Set<Subscription> touched = new LinkedHashSet<>();
            synchronized (lock) {
                if (n <= 0) {
                    detach(touched);
                    if (error == null) {
                        error = new IllegalArgumentException("request must be positive: " + n);
                    }
                } else {
                    final BoxState<Subscription> state = boxes.get(box);
                    if (state != null) {
                        state.request(this, n);
                        deliver(state, clock.millis(), touched);
                    }
                }
            }
            touched.add(this);
            drainAll(touched);
        }

        @Override
        public void cancel() {
            final Set<Subscription> touched = new LinkedHashSet<>();
            synchronized (lock) {
                terminated = true;
                detach(touched);
            }
            drainAll(touched);
        }

        private void start() {
            started = true;
            drain();
        }

        private void drain() {
            if (!started || wip.getAndIncrement() != 0) {
                return;
            }
            int missed = 1;
            while (missed != 0) {
                final List<Reply> batch = new ArrayList<>();
                Throwable failure = null;
                synchronized (lock) {
                    if (!terminated && error != null) {
                        failure = error;
                        terminated = true;
                    } else if (!terminated) {
                        batch.addAll(pending);
                    }
                    pending.clear();
                }
                batch.forEach(subscriber::onNext);
                if (failure != null) {
                    subscriber.onError(failure);
                }
                missed = wip.addAndGet(-missed);
            }
        }

        /**
         * Leaves the box: the results it holds go to the other subscriptions. Under the lock.
         */
        private void detach(Set<Subscription> touched) {
            final BoxState<Subscription> state = boxes.get(box);
            if (state == null || !state.unsubscribe(this)) {
                return;
            }
            pending.clear();
            deliver(state, clock.millis(), touched);
            forgetIfIdle(box, state);
        }
    }
}
