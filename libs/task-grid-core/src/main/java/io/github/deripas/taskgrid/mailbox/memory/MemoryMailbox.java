package io.github.deripas.taskgrid.mailbox.memory;

import io.github.deripas.taskgrid.mailbox.Box;
import io.github.deripas.taskgrid.mailbox.Mailbox;
import io.github.deripas.taskgrid.mailbox.MailboxSettings;
import io.github.deripas.taskgrid.mailbox.Reply;
import io.github.deripas.taskgrid.mailbox.Reservation;
import io.github.deripas.taskgrid.mailbox.TooManySubscriptionsException;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.TaskResult;

import java.time.Clock;
import java.time.Instant;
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
 * the process stops. Expired requests are evicted on the next call, without a background thread; an empty box without
 * a subscription is forgotten.
 * <p>
 * Results are handed to the subscriptions under the lock, into a queue of each; signals of a subscription come out of
 * the lock from the thread that caused them (a put, an ack, a request, the end of another subscription), one at a time.
 */
public final class MemoryMailbox implements Mailbox {
    private final Object lock = new Object();
    private final MailboxSettings settings;
    private final Clock clock;
    private final Map<Box, BoxState> boxes = new HashMap<>();
    /**
     * Requests of all boxes in the order of their last change, which is also the order of expiry.
     */
    private final LinkedHashMap<RequestId, Entry> entries = new LinkedHashMap<>();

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
            final Instant now = clock.instant();
            evictExpired(now, touched);
            final BoxState state = boxes.get(box);
            final Entry entry = state == null ? null : state.entries.get(request.id());
            if (entry != null) {
                reservation = entry.result() == null ? Reservation.PENDING : Reservation.DONE;
            } else if (state != null && state.entries.size() >= settings.limit()) {
                reservation = Reservation.FULL;
            } else {
                reservation = Reservation.NEW;
            }
            if (reservation == Reservation.NEW || reservation == Reservation.PENDING) {
                change(box, request.id(), new Entry(null, now.plus(settings.ttl())));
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
            evictExpired(clock.instant(), touched);
            final BoxState state = boxes.get(box);
            if (state != null) {
                final Entry entry = state.entries.get(request.id());
                if (entry != null && entry.result() == null) {
                    remove(box, state, request.id());
                }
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
            final Instant now = clock.instant();
            evictExpired(now, touched);
            dispatch(change(box, request.id(), new Entry(result, now.plus(settings.ttl()))), touched);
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
        final Subscription subscription = new Subscription(box, prefetch, subscriber);
        final Set<Subscription> touched = new LinkedHashSet<>();
        synchronized (lock) {
            evictExpired(clock.instant(), touched);
            final BoxState state = boxes.computeIfAbsent(box, b -> new BoxState());
            if (state.subscriptions.size() >= settings.subscriptions()) {
                subscription.error = new TooManySubscriptionsException(box, settings.subscriptions());
                forgetIfIdle(box, state);
            } else {
                state.subscriptions.add(subscription);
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
            evictExpired(clock.instant(), touched);
            final BoxState state = boxes.get(box);
            if (state != null) {
                for (ClientTaskId id : ids) {
                    final Entry entry = state.entries.get(id);
                    if (entry != null && entry.result() != null) {
                        remove(box, state, id);
                    }
                }
                dispatch(state, touched);
            }
        }
        drainAll(touched);
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Puts the request at the end of both orders: of its box (delivery) and of all tasks (expiry). A result put again
     * stays with the subscription that holds it.
     */
    private BoxState change(
        Box box,
        ClientTaskId id,
        Entry entry
    ) {
        final BoxState state = boxes.computeIfAbsent(box, b -> new BoxState());
        state.entries.remove(id);
        state.entries.put(id, entry);
        final RequestId request = box.request(id);
        entries.remove(request);
        entries.put(request, entry);
        return state;
    }

    private void remove(
        Box box,
        BoxState state,
        ClientTaskId id
    ) {
        state.entries.remove(id);
        entries.remove(box.request(id));
        unhold(state, id);
        forgetIfIdle(box, state);
    }

    /**
     * Drops the expired requests; the boxes whose subscriptions held some of them hand out the next results.
     */
    private void evictExpired(Instant now, Set<Subscription> touched) {
        final Set<BoxState> freed = new LinkedHashSet<>();
        final Iterator<Map.Entry<RequestId, Entry>> it = entries.entrySet().iterator();
        while (it.hasNext()) {
            final Map.Entry<RequestId, Entry> next = it.next();
            if (next.getValue().expiresAt().isAfter(now)) {
                break;
            }
            it.remove();
            final RequestId request = next.getKey();
            final Box box = Box.of(request);
            final BoxState state = boxes.get(box);
            state.entries.remove(request.id());
            if (unhold(state, request.id())) {
                freed.add(state);
            }
            forgetIfIdle(box, state);
        }
        freed.forEach(state -> dispatch(state, touched));
    }

    /**
     * Whether a subscription held the result.
     */
    private boolean unhold(BoxState state, ClientTaskId id) {
        final Subscription holder = state.holders.remove(id);
        if (holder == null) {
            return false;
        }
        holder.held.remove(id);
        return true;
    }

    /**
     * Hands the results of the box held by nobody, in its order, each to the subscription with the fewest held that
     * has demand and room within its prefetch. Under the lock.
     */
    private void dispatch(BoxState state, Set<Subscription> touched) {
        if (state.subscriptions.isEmpty()) {
            return;
        }
        for (Map.Entry<ClientTaskId, Entry> next : state.entries.entrySet()) {
            final TaskResult result = next.getValue().result();
            if (result == null || state.holders.containsKey(next.getKey())) {
                continue;
            }
            final Subscription taker = taker(state);
            if (taker == null) {
                return;
            }
            state.holders.put(next.getKey(), taker);
            taker.held.add(next.getKey());
            taker.pending.add(new Reply(next.getKey(), result));
            taker.demand--;
            touched.add(taker);
        }
    }

    private void forgetIfIdle(Box box, BoxState state) {
        if (state.entries.isEmpty() && state.subscriptions.isEmpty()) {
            boxes.remove(box);
        }
    }

    private static Subscription taker(BoxState state) {
        Subscription taker = null;
        for (Subscription subscription : state.subscriptions) {
            if (subscription.demand > 0
                && subscription.held.size() < subscription.prefetch
                && (taker == null || subscription.held.size() < taker.held.size())) {
                taker = subscription;
            }
        }
        return taker;
    }

    private static void drainAll(Collection<Subscription> touched) {
        touched.forEach(Subscription::drain);
    }

    /**
     * Requests of a box by their ids, in the order of their last change, its subscriptions and which of them holds
     * each result sent and not acknowledged; guarded by the lock.
     */
    private static final class BoxState {
        private final LinkedHashMap<ClientTaskId, Entry> entries = new LinkedHashMap<>();
        private final List<Subscription> subscriptions = new ArrayList<>();
        private final Map<ClientTaskId, Subscription> holders = new HashMap<>();
    }

    /**
     * A reservation ({@code result} is {@code null}) or a result waiting for its acknowledgement.
     */
    private record Entry(
        TaskResult result,
        Instant expiresAt
    ) {
    }

    /**
     * Sends the replies handed to it, within its demand. Its state is guarded by the lock of the mailbox; signals go
     * out of the lock, one drain at a time ({@code wip}).
     */
    private final class Subscription implements Flow.Subscription {
        private final Box box;
        private final int prefetch;
        private final Flow.Subscriber<? super Reply> subscriber;
        private final AtomicInteger wip = new AtomicInteger();
        /**
         * Ids of the results this subscription holds: sent or about to be, not acknowledged.
         */
        private final Set<ClientTaskId> held = new LinkedHashSet<>();
        /**
         * Handed to this subscription and not sent yet.
         */
        private final ArrayDeque<Reply> pending = new ArrayDeque<>();
        private long demand;
        private Throwable error;
        private boolean terminated;
        private volatile boolean started;

        private Subscription(
            Box box,
            int prefetch,
            Flow.Subscriber<? super Reply> subscriber
        ) {
            this.box = box;
            this.prefetch = prefetch;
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
                    demand = demand + n < 0 ? Long.MAX_VALUE : demand + n;
                    final BoxState state = boxes.get(box);
                    if (state != null) {
                        dispatch(state, touched);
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
            final BoxState state = boxes.get(box);
            if (state == null || !state.subscriptions.remove(this)) {
                return;
            }
            held.forEach(state.holders::remove);
            held.clear();
            pending.clear();
            dispatch(state, touched);
            forgetIfIdle(box, state);
        }
    }
}
