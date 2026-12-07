package io.github.deripas.taskgrid.mailbox.box;

import io.github.deripas.taskgrid.mailbox.MailboxSettings;
import io.github.deripas.taskgrid.mailbox.Reply;
import io.github.deripas.taskgrid.mailbox.Reservation;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.TaskResult;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * One box of a mailbox: its requests in the order of their last change and its subscriptions, the same for every
 * engine (in-memory, Pekko).
 * <ul>
 *   <li>Requests: a reservation or a result waiting for its acknowledgement, each with its expiry. They are the
 *   persistent part: a decision ({@link #reserve}, {@link #releasable}, {@link #acknowledgeable}, {@link #expired})
 *   does not change the state; a change ({@link #reserved}, {@link #released}, {@link #stored}, {@link #removed}) is
 *   applied by the engine - right away in memory, after its event is persisted in Pekko, and on replay.</li>
 *   <li>Subscriptions: not persisted. A result is free or held by one subscription: sent and not acknowledged.
 *   {@link #deliver} hands the free results, in the order of the box, each to the subscription with the fewest held
 *   that has demand and room within its prefetch; the engine sends them. A subscription that ends or starts over frees
 *   what it holds.</li>
 * </ul>
 * The order of change is taken for the order of expiry: one ttl for a box. A ttl changed between restarts or clocks
 * of nodes apart move an expiry by at most that difference: a request expires no earlier than those changed before
 * it.
 * <p>
 * No threads, no clock, no I/O: time is a parameter (epoch ms). Methods are called one at a time. Each call costs
 * what it touches: a result handed out, an expired request; the subscriptions of a box are few
 * ({@link MailboxSettings#subscriptions}) and are scanned to choose a taker.
 *
 * @param <S> a subscription of the engine, by {@code equals}
 */
public final class BoxState<S> {
    /**
     * A reservation ({@code result} is {@code null}) or a result waiting for its acknowledgement.
     */
    public record Entry(
        ClientTaskId id,
        TaskResult result,
        long expiresAt
    ) {
    }

    /**
     * A result handed to a subscription: the engine sends it.
     */
    public record Delivery<S>(
        S subscription,
        Reply reply
    ) {
    }

    private final MailboxSettings settings;
    /**
     * Requests in the order of their last change.
     */
    private final LinkedHashMap<ClientTaskId, Item> entries = new LinkedHashMap<>();
    /**
     * Results held by nobody, by the number of their last change: the order of the box.
     */
    private final TreeMap<Long, Entry> free = new TreeMap<>();
    /**
     * The subscription of each result sent and not acknowledged.
     */
    private final Map<ClientTaskId, S> holders = new HashMap<>();
    /**
     * Subscriptions in the order they came.
     */
    private final LinkedHashMap<S, Channel> subscriptions = new LinkedHashMap<>();
    private long changes;

    public BoxState(MailboxSettings settings) {
        this.settings = settings;
    }

    /**
     * The requests of a snapshot ({@link #entries}), without subscriptions.
     */
    public static <S> BoxState<S> restore(MailboxSettings settings, List<Entry> entries) {
        final BoxState<S> state = new BoxState<>(settings);
        entries.forEach(state::change);
        return state;
    }

    /**
     * What a reservation of the request would be; {@link Reservation#NEW} and {@link Reservation#PENDING} take the
     * place: {@link #reserved}.
     */
    public Reservation reserve(ClientTaskId id, long now) {
        final Item item = entries.get(id);
        if (item != null && item.entry().expiresAt() > now) {
            return item.entry().result() == null
                ? Reservation.PENDING
                : Reservation.DONE;
        }
        return live(now) >= settings.limit()
            ? Reservation.FULL
            : Reservation.NEW;
    }

    /**
     * A reservation without a result: {@link #released} frees it.
     */
    public boolean releasable(ClientTaskId id) {
        final Item item = entries.get(id);
        return item != null && item.entry().result() == null;
    }

    /**
     * Of the ids, those with a result: {@link #removed} acknowledges them; the others are ignored.
     */
    public List<ClientTaskId> acknowledgeable(Collection<ClientTaskId> ids) {
        final Set<ClientTaskId> out = new LinkedHashSet<>();
        for (ClientTaskId id : ids) {
            final Item item = entries.get(id);
            if (item != null && item.entry().result() != null) {
                out.add(id);
            }
        }
        return List.copyOf(out);
    }

    /**
     * Requests expired at {@code now}: {@link #removed} drops them.
     */
    public List<ClientTaskId> expired(long now) {
        final List<ClientTaskId> out = new ArrayList<>();
        for (Item item : entries.values()) {
            if (item.entry().expiresAt() > now) {
                break;
            }
            out.add(item.entry().id());
        }
        return out;
    }

    /**
     * The earliest expiry of a request, {@link Long#MAX_VALUE} - none.
     */
    public long nextExpiry() {
        final Iterator<Item> first = entries.values().iterator();
        return first.hasNext()
            ? first.next().entry().expiresAt()
            : Long.MAX_VALUE;
    }

    /**
     * No requests.
     */
    public boolean isEmpty() {
        return entries.isEmpty();
    }

    public boolean hasSubscriptions() {
        return !subscriptions.isEmpty();
    }

    /**
     * The requests in their order: a snapshot, see {@link #restore}.
     */
    public List<Entry> entries() {
        final List<Entry> out = new ArrayList<>(entries.size());
        entries.values().forEach(item -> out.add(item.entry()));
        return out;
    }

    public void reserved(ClientTaskId id, long expiresAt) {
        change(new Entry(id, null, expiresAt));
    }

    public void released(ClientTaskId id) {
        remove(id);
    }

    /**
     * A result put again stays with the subscription that holds it.
     */
    public void stored(
        ClientTaskId id,
        TaskResult result,
        long expiresAt
    ) {
        change(new Entry(id, result, expiresAt));
    }

    /**
     * Acknowledged or expired.
     */
    public void removed(Collection<ClientTaskId> ids) {
        ids.forEach(this::remove);
    }

    /**
     * A new subscription, or a known one that starts over: what it held is free, its demand is the one given.
     *
     * @return {@code false} - refused, the box has {@link MailboxSettings#subscriptions} subscriptions
     */
    public boolean subscribe(
        S subscription,
        int prefetch,
        long demand
    ) {
        final Channel known = subscriptions.get(subscription);
        if (known != null) {
            free(known);
        } else if (subscriptions.size() >= settings.subscriptions()) {
            return false;
        }
        subscriptions.put(subscription, new Channel(prefetch, demand));
        return true;
    }

    /**
     * The subscription leaves the box: what it held is free.
     *
     * @return {@code false} - not known
     */
    public boolean unsubscribe(S subscription) {
        final Channel channel = subscriptions.remove(subscription);
        if (channel == null) {
            return false;
        }
        free(channel);
        return true;
    }

    public boolean knows(S subscription) {
        return subscriptions.containsKey(subscription);
    }

    /**
     * More demand of a known subscription; an unknown one is ignored.
     */
    public void request(S subscription, long n) {
        final Channel channel = subscriptions.get(subscription);
        if (channel != null) {
            channel.demand = channel.demand + n < 0
                ? Long.MAX_VALUE
                : channel.demand + n;
        }
    }

    /**
     * Hands the free results not expired at {@code now}, in the order of the box, each to the subscription with the
     * fewest held that has demand and room within its prefetch; they are held from now on.
     */
    public List<Delivery<S>> deliver(long now) {
        if (subscriptions.isEmpty() || free.isEmpty()) {
            return List.of();
        }
        final List<Delivery<S>> out = new ArrayList<>();
        final Iterator<Entry> it = free.values().iterator();
        while (it.hasNext()) {
            final Entry entry = it.next();
            if (entry.expiresAt() <= now) {
                // about to expire: the engine removes it
                continue;
            }
            final Map.Entry<S, Channel> taker = taker();
            if (taker == null) {
                break;
            }
            it.remove();
            holders.put(entry.id(), taker.getKey());
            taker.getValue().held.add(entry.id());
            taker.getValue().demand--;
            out.add(new Delivery<>(taker.getKey(), new Reply(entry.id(), entry.result())));
        }
        return out;
    }

    /**
     * Requests not expired at {@code now}: all but the expired ones at the head of the order.
     */
    private int live(long now) {
        int expired = 0;
        for (Item item : entries.values()) {
            if (item.entry().expiresAt() > now) {
                break;
            }
            expired++;
        }
        return entries.size() - expired;
    }

    /**
     * Puts the request at the end of the order; a result held stays held, a reservation is held by nobody.
     */
    private void change(Entry entry) {
        final Item old = entries.remove(entry.id());
        if (old != null) {
            free.remove(old.change());
        }
        final Item item = new Item(entry, ++changes);
        entries.put(entry.id(), item);
        if (entry.result() == null) {
            unhold(entry.id());
        } else if (!holders.containsKey(entry.id())) {
            free.put(item.change(), entry);
        }
    }

    private void remove(ClientTaskId id) {
        final Item item = entries.remove(id);
        if (item != null) {
            free.remove(item.change());
        }
        unhold(id);
    }

    private void unhold(ClientTaskId id) {
        final S holder = holders.remove(id);
        if (holder != null) {
            subscriptions.get(holder).held.remove(id);
        }
    }

    /**
     * The results the channel holds are free again, in their places in the order of the box.
     */
    private void free(Channel channel) {
        for (ClientTaskId id : channel.held) {
            holders.remove(id);
            final Item item = entries.get(id);
            if (item != null && item.entry().result() != null) {
                free.put(item.change(), item.entry());
            }
        }
        channel.held.clear();
    }

    private Map.Entry<S, Channel> taker() {
        Map.Entry<S, Channel> taker = null;
        for (Map.Entry<S, Channel> next : subscriptions.entrySet()) {
            final Channel channel = next.getValue();
            if (channel.demand > 0
                && channel.held.size() < channel.prefetch
                && (taker == null || channel.held.size() < taker.getValue().held.size())) {
                taker = next;
            }
        }
        return taker;
    }

    /**
     * A request and the number of its last change in the box.
     */
    private record Item(
        Entry entry,
        long change
    ) {
    }

    /**
     * A subscription in the box: its prefetch, the demand not served yet and the results it holds.
     */
    private static final class Channel {
        private final int prefetch;
        private final Set<ClientTaskId> held = new HashSet<>();
        private long demand;

        private Channel(int prefetch, long demand) {
            this.prefetch = prefetch;
            this.demand = demand;
        }
    }
}
