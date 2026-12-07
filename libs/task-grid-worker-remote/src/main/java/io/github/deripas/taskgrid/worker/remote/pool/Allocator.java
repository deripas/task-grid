package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Assignment;
import io.github.deripas.taskgrid.worker.AttemptCallback;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.Worker;
import io.github.deripas.taskgrid.worker.remote.domain.AttemptBounds;
import io.github.deripas.taskgrid.worker.remote.domain.InlinePayload;
import io.github.deripas.taskgrid.worker.remote.domain.Load;
import io.github.deripas.taskgrid.worker.remote.domain.RunnerHello;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.port.SessionChannel;
import io.github.deripas.taskgrid.worker.remote.settings.Fence;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.random.RandomGenerator;

/**
 * Distribution of the attempts of one kind among its runners - the pool of the kind over the sessions it holds (in a
 * cluster: the sessions of one node): an attempt is sent to a runner only when that runner has granted credit (its
 * free slots). Which session takes an attempt - {@link Placement}; the attempts given to runners - {@link Ledger}.
 * <ul>
 *   <li>An attempt waits for credit of its candidates.</li>
 *   <li>With an affinity key ({@link Worker#AFFINITY_KEY}): the candidate is the best runner by HRW(key, worker id);
 *   no credit within affinity-wait - the three best, within twice as long - all.</li>
 *   <li>Without one: credit of any runner takes it; of the runners with credit the better of two random ones.</li>
 *   <li>One waiting attempt per task: another one of the same task - the higher number stays, the other is accepted
 *   and dropped (the queue has moved on, or it is a duplicate of the waiting one).</li>
 *   <li>Only an attempt with an inline payload goes to a runner ({@link InlinePayload}): another one is rejected.</li>
 *   <li>Attempts in progress belong to the runner process (worker id + instance id), not to its session: a session
 *   is only the channel to send attempts and receive credit. A new session of the same process supersedes
 *   the previous one as the channel; the attempts stay in progress, their results may come through any session
 *   or any node.</li>
 *   <li>An attempt never runs twice at the same time: an attempt given to a channel may run until its {@link Fence}
 *   window is over. Reassigned in the pool - put back to wait for credit of other runners with the same attempt
 *   number, the queue does not see it - only when it surely did not run: the write to the channel failed, or the
 *   runner did not call the handler ({@link #notStarted}).</li>
 *   <li>A process lost - killed, or its link broken - leaves its attempts unknown: it may have run them and their
 *   results may have reached the queue through another node while this pool did not hear of it. Such an attempt is
 *   reported as RETRY once its window is over; the queue ignores it when the attempt is not current any more (it does
 *   not run a finished attempt again while the next task of the partition runs), otherwise counts it and hands out
 *   the next one. Lost: the session is broken and the process does not reconnect within the window, a new instance id
 *   under the same worker id (the process was restarted; its handler calls may outlive it), a process lost while
 *   draining (drain timeout). A graceful stop leaves nothing unknown: the runner finishes its attempts and delivers
 *   their results.</li>
 *   <li>An attempt of a live session without a result for its window and one more is reported as RETRY the same way:
 *   its result was lost on the way to this pool, it would count as busy for the life of the session otherwise.</li>
 *   <li>A draining session gets no more attempts and ends when its attempts in progress are completed.</li>
 *   <li>An attempt of the queue ({@link #assign}) without credit within assign-timeout is a technical failure:
 *   accepted and reported as RETRY, the queue counts the attempt and hands it out again (the pool may be scaling
 *   up).</li>
 *   <li>An attempt offered by another pool ({@link #place}) is given back when it is not sent within
 *   {@link RemoteSettings#offerHold}: rejected, not written - the other pool offers it elsewhere.</li>
 *   <li>A failed write to a session channel closes the session as lost; the attempt is distributed again. A write that
 *   throws (an attempt the channel cannot send) rejects that attempt only.</li>
 *   <li>Balance: the engine decides when this pool has too many sessions; the session with the fewest attempts in
 *   progress moves ({@link #moveIdlest}), its process connects elsewhere, its attempts wait for it as after a
 *   break.</li>
 *   <li>The pool is closed (the node stops): waiting attempts of the queue are reported as RETRY, offered ones are
 *   given back, the sessions are closed. The attempts in progress are forgotten, not retried: the queue retries one
 *   without a result after its attempt timeout. The same for a result or a "not started" attempt the pool does not
 *   know: a later attempt is better than a second one.</li>
 * </ul>
 * Pure state machine: no threads, time is a parameter. Methods are called sequentially, one thread at a time;
 * events and the periodic {@link #tick} are delivered by the engine (an actor of the cluster).
 */
@Slf4j
public final class Allocator {
    private final Kind kind;
    private final RemoteSettings settings;
    private final AttemptCallback callback;
    private final AttemptBounds bounds;
    /**
     * How long after it is given to a channel an attempt may run, ms.
     */
    private final long window;
    /**
     * Session id -> session.
     */
    private final Map<String, Slot> slots = new LinkedHashMap<>();
    private final Ledger ledger;
    private final Placement placement;
    /**
     * Failed writes: sessions are closed and their attempts distributed again in flush, after the current pass.
     */
    private final List<Slot> failed = new ArrayList<>();
    private final List<Waiting> bounced = new ArrayList<>();

    public Allocator(
        Kind kind,
        RemoteSettings settings,
        AttemptCallback callback
    ) {
        this(kind, settings, callback, new SplittableRandom());
    }

    /**
     * With the random source of the placement (tests).
     */
    Allocator(
        Kind kind,
        RemoteSettings settings,
        AttemptCallback callback,
        RandomGenerator random
    ) {
        this.kind = kind;
        this.settings = settings;
        this.callback = callback;
        this.bounds = settings.fence().bounds(kind);
        this.window = settings.fence().window(kind).toMillis();
        this.ledger = new Ledger(window);
        this.placement = new Placement(settings, random);
    }

    /**
     * An attempt from the queue; {@code reply} completes when it is sent to a runner or accepted for a retry; rejected -
     * it cannot go to a runner.
     */
    public void assign(
        Attempt attempt,
        CompletableFuture<Assignment> reply,
        long now
    ) {
        if (InlinePayload.of(attempt) == null) {
            reply.complete(new Assignment.Rejected(InlinePayload.REQUIRED));
            return;
        }
        add(new Waiting(attempt, reply, now, now + settings.assignTimeout().toMillis(), false), now);
    }

    /**
     * An attempt offered by another pool: {@code reply} is accepted when it is sent to a runner, rejected (given back,
     * not written) when no credit comes within {@link RemoteSettings#offerHold}.
     */
    public void place(
        Attempt attempt,
        CompletableFuture<Assignment> reply,
        long now
    ) {
        if (InlinePayload.of(attempt) == null) {
            reply.complete(new Assignment.Rejected(InlinePayload.REQUIRED));
            return;
        }
        final Waiting w = new Waiting(attempt, reply, now, now, true);
        w.expiresAt = now + settings.offerHold(w.keyed()).toMillis();
        add(w, now);
    }

    /**
     * A session is opened. The same process (worker id and instance id) - the previous session is superseded as the
     * channel, the attempts in progress stay; another instance id - the attempts of the previous process are reported
     * when their window is over.
     */
    public void join(
        String sessionId,
        RunnerHello hello,
        SessionChannel channel,
        long now
    ) {
        Member m = ledger.member(hello.workerId());
        if (m != null && !m.instanceId.equals(hello.instanceId())) {
            if (m.session != null) {
                redeliver(end(m.session, "process restarted"), now);
            }
            ledger.fence(m, "process of " + m.workerId + " restarted");
            m = null;
        }
        if (m == null) {
            m = ledger.admit(hello.workerId(), hello.instanceId());
        } else if (m.session != null) {
            redeliver(end(m.session, "superseded"), now);
        }
        final Slot s = new Slot(sessionId, m, hello.capacity(), channel);
        slots.put(sessionId, s);
        m.session = s;
        placement.open(s);
        log.info("Session opened: worker={} instance={} kind={} capacity={} inProgress={}",
            m.workerId, m.instanceId, kind, hello.capacity(), m.inProgress.size());
        flush(now);
    }

    /**
     * The session is closed by the runner side (broken, cancelled): the process is lost until it reconnects.
     */
    public void leave(
        String sessionId,
        String reason,
        long now
    ) {
        final Slot s = slots.get(sessionId);
        if (s != null) {
            redeliver(end(s, reason), now);
            ledger.lost(s.member);
            flush(now);
        }
    }

    /**
     * The runner stops: no more attempts for the session; it ends once its attempts in progress are completed.
     */
    public void drain(String sessionId, long now) {
        final Slot s = slots.get(sessionId);
        if (s == null || s.draining) {
            return;
        }
        s.draining = true;
        s.member.draining = true;
        log.info("Session draining: worker={} kind={} inProgress={}", s.workerId(), kind, s.member.inProgress.size());
        redeliver(placement.leave(s), now);
        if (s.member.inProgress.isEmpty()) {
            end(s, "drained");
            ledger.forget(s.member);
        }
        flush(now);
    }

    /**
     * Credit of a session: attempts with session numbers up to {@code limit} may be sent. The limit is absolute:
     * a smaller one than known is a late message.
     */
    public void credited(
        String sessionId,
        long limit,
        long now
    ) {
        final Slot s = slots.get(sessionId);
        if (s == null || limit <= s.limit) {
            return;
        }
        s.limit = limit;
        while (s.usable() > 0) {
            final Waiting w = placement.next(s);
            if (w == null) {
                break;
            }
            deliver(s, w, now);
        }
        flush(now);
    }

    /**
     * The result of an attempt came from the runner, through any of its sessions: it is no longer in progress there.
     * {@code false} - the attempt is not known here.
     */
    public boolean completed(
        WorkerId workerId,
        TaskId taskId,
        int attempt
    ) {
        return take(workerId, taskId, attempt) != null;
    }

    /**
     * The runner did not call the handler for the attempt (too late after receipt, no free slot): it waits for credit
     * again with the same number, the queue does not see it. {@code false} - the attempt is not known here.
     */
    public boolean notStarted(
        WorkerId workerId,
        TaskId taskId,
        int attempt,
        long now
    ) {
        final Sent sent = take(workerId, taskId, attempt);
        if (sent == null) {
            return false;
        }
        log.info("Attempt not started, waits again: worker={} task={} attempt={}", workerId, taskId, attempt);
        // the queue took this attempt long ago and waits for its result only: a rejection now is a RETRY for it
        final CompletableFuture<Assignment> reply = new CompletableFuture<>();
        reply.thenAccept(assignment -> {
            if (assignment instanceof Assignment.Rejected rejected) {
                callback.complete(AttemptResult.retry(sent.attempt(), rejected.reason()));
            }
        });
        final Waiting w = new Waiting(sent.attempt(), reply, now, now + settings.assignTimeout().toMillis(), false);
        if (enqueue(w, now)) {
            tryDeliver(w, now);
        }
        flush(now);
        return true;
    }

    /**
     * Periodically: report the attempts in progress whose window is over (of lost, gone and silent processes), widen
     * candidates of waiting attempts, retry those waiting longer than assign-timeout.
     */
    public void tick(long now) {
        for (Ledger.Expired e : ledger.expire(now)) {
            log.info("Attempt retried after its window without a result: kind={} reason={} task={} attempt={}", kind,
                e.reason(), e.attempt().task().id(), e.attempt().number());
            callback.complete(AttemptResult.retry(e.attempt(), "no result within " + settings.fence().window(kind) + " ("
                + e.reason() + ")"));
        }
        // a draining process whose last attempts expired ends its session, as with its last result
        for (Slot s : List.copyOf(slots.values())) {
            if (s.draining && s.member.session == s && s.member.inProgress.isEmpty()) {
                end(s, "drained");
                ledger.forget(s.member);
            }
        }
        for (Waiting w : placement.all()) {
            if (placement.get(w.taskId()) != w) {
                continue;
            }
            if (w.expiresAt < now) {
                placement.remove(w);
                if (w.giveBack) {
                    w.reply.complete(new Assignment.Rejected("no credit within " + (now - w.since) + " ms"));
                } else {
                    w.reply.complete(new Assignment.Accepted());
                    callback.complete(AttemptResult.retry(w.attempt, "no credit from runners of kind " + kind + " within "
                        + settings.assignTimeout()));
                }
            } else if (placement.widen(w, now)) {
                tryDeliver(w, now);
            }
        }
        flush(now);
    }

    /**
     * Balance: the open session with the fewest attempts in progress moves - the runner connects to another node, its
     * attempts in progress wait for it as after a break. {@code false} - no open session.
     */
    public boolean moveIdlest(long now) {
        final Slot s = slots.values().stream()
            .filter(Slot::open)
            .min(Comparator.comparingInt(slot -> slot.member.inProgress.size()))
            .orElse(null);
        if (s == null) {
            return false;
        }
        slots.remove(s.sessionId, s);
        s.channel.move();
        if (s.member.session == s) {
            s.member.session = null;
        }
        log.info("Session moves: worker={} kind={} sessions={} inProgress={}", s.workerId(), kind, slots.size(),
            s.member.inProgress.size());
        redeliver(placement.leave(s), now);
        ledger.lost(s.member);
        flush(now);
        return true;
    }

    /**
     * The pool is closed (the node stops, the engine fails): waiting attempts of the queue are reported as RETRY,
     * offered ones are given back, the sessions are closed - their runners connect elsewhere; attempts in progress are
     * left to their runners (the queue retries one without a result after its attempt timeout).
     */
    public void close(String reason) {
        final List<Waiting> waiting = placement.all();
        for (Waiting w : waiting) {
            if (w.giveBack) {
                w.reply.complete(new Assignment.Rejected(reason));
            } else {
                w.reply.complete(new Assignment.Accepted());
                callback.complete(AttemptResult.retry(w.attempt, reason));
            }
        }
        log.info("Pool closed: kind={} reason={} sessions={} waiting={} fenced={}", kind, reason, slots.size(),
            waiting.size(), ledger.fenced());
        slots.values().forEach(slot -> slot.channel.close());
        placement.clear();
        slots.clear();
        ledger.clear();
        failed.clear();
        bounced.clear();
    }

    /**
     * Sessions of the kind, also draining ones.
     */
    public int sessions() {
        return slots.size();
    }

    /**
     * Open sessions (neither failed nor draining): worker id -> capacity.
     */
    public Map<WorkerId, Integer> openSessions() {
        final Map<WorkerId, Integer> open = new LinkedHashMap<>();
        slots.values().stream().filter(Slot::open).forEach(s -> open.put(s.workerId(), s.capacity));
        return open;
    }

    /**
     * Credit not used yet minus the attempts waiting for it: below zero - a backlog.
     */
    public long free() {
        return slots.values().stream().mapToLong(Slot::usable).sum() - placement.size();
    }

    /**
     * The process is known here: it has a session or attempts in progress.
     */
    public boolean knows(WorkerId workerId) {
        return ledger.knows(workerId);
    }

    /**
     * Nothing here: no session, no waiting attempt, no attempt in progress - the engine may stop the pool.
     */
    public boolean idle() {
        return slots.isEmpty() && placement.size() == 0 && ledger.busy() == 0;
    }

    /**
     * Load of the pool: waiting attempts, attempts in progress (also of processes without a session, until they rejoin
     * or their attempts are reported), capacity of the sessions.
     */
    public Load load() {
        final long capacity = slots.values().stream().mapToLong(s -> s.capacity).sum();
        return new Load(placement.size(), ledger.busy(), capacity);
    }

    /**
     * After an event: close sessions with failed writes, distribute their attempts again.
     */
    private void flush(long now) {
        while (!failed.isEmpty()) {
            final List<Slot> gone = List.copyOf(failed);
            failed.clear();
            final List<Waiting> affected = new ArrayList<>();
            for (Slot s : gone) {
                if (slots.get(s.sessionId) == s) {
                    affected.addAll(end(s, "send failed"));
                    ledger.lost(s.member);
                }
            }
            final List<Waiting> again = List.copyOf(bounced);
            bounced.clear();
            for (Waiting w : again) {
                if (enqueue(w, now)) {
                    tryDeliver(w, now);
                }
            }
            redeliver(affected, now);
        }
    }

    private void add(Waiting w, long now) {
        if (enqueue(w, now)) {
            tryDeliver(w, now);
        }
        flush(now);
    }

    /**
     * One waiting attempt per task: of two, the higher number stays (the queue has moved on), the same number - the one
     * already waiting; the other is accepted and dropped. {@code false} - {@code w} is dropped.
     */
    private boolean enqueue(Waiting w, long now) {
        final Waiting existing = placement.get(w.taskId());
        if (existing != null) {
            if (existing.number() >= w.number()) {
                log.warn("Attempt already waiting, the other one dropped: kind={} task={} waiting={} dropped={}", kind,
                    w.taskId(), existing.number(), w.number());
                w.reply.complete(new Assignment.Accepted());
                return false;
            }
            log.warn("Attempt superseded by a newer one of its task, dropped: kind={} task={} dropped={} waiting={}", kind,
                w.taskId(), existing.number(), w.number());
            placement.remove(existing);
            existing.reply.complete(new Assignment.Accepted());
        }
        placement.add(w, now);
        return true;
    }

    /**
     * If one of its candidates has credit - sends it right away.
     */
    private void tryDeliver(Waiting w, long now) {
        final Slot s = placement.choose(w);
        if (s != null) {
            deliver(s, w, now);
        }
    }

    /**
     * The attempts got other candidates: those still waiting are sent if one has credit.
     */
    private void redeliver(List<Waiting> affected, long now) {
        for (Waiting w : affected) {
            if (placement.get(w.taskId()) == w) {
                tryDeliver(w, now);
            }
        }
    }

    private void deliver(
        Slot s,
        Waiting w,
        long now
    ) {
        placement.remove(w);
        final boolean written;
        try {
            written = s.channel.attempt(w.attempt, bounds);
        } catch (RuntimeException e) {
            log.error("Attempt cannot be sent to a runner, rejected: worker={} task={} attempt={}", s.workerId(), w.taskId(),
                w.number(), e);
            w.reply.complete(new Assignment.Rejected("not sent to a runner: " + e.getMessage()));
            return;
        }
        if (!written) {
            log.warn("Session send failed: worker={} task={}", s.workerId(), w.taskId());
            if (!s.failed) {
                s.failed = true;
                failed.add(s);
            }
            bounced.add(w);
            return;
        }
        s.delivered++;
        ledger.sent(s.member, w.attempt, now + window);
        log.debug("Attempt sent: worker={} task={} attempt={} waitMs={}", s.workerId(), w.taskId(), w.number(), now - w.since);
        w.reply.complete(new Assignment.Accepted());
    }

    /**
     * The session ends as a channel: it is closed, the attempts in progress stay with its process. Returns the waiting
     * attempts linked to it - they have other candidates now. Empty - already closed.
     */
    private List<Waiting> end(Slot s, String reason) {
        if (!slots.remove(s.sessionId, s)) {
            return List.of();
        }
        s.channel.close();
        if (s.member.session == s) {
            s.member.session = null;
        }
        log.info("Session closed: worker={} kind={} reason={} inProgress={}", s.workerId(), kind, reason, s.member.inProgress.size());
        return placement.leave(s);
    }

    /**
     * The attempt is no longer in progress at the process; a draining process without attempts ends its session.
     */
    private Sent take(
        WorkerId workerId,
        TaskId taskId,
        int attempt
    ) {
        final Member m = ledger.member(workerId);
        final Sent sent = ledger.take(workerId, taskId, attempt);
        if (sent != null && m != null && m.draining && m.inProgress.isEmpty() && m.session != null) {
            end(m.session, "drained");
            ledger.forget(m);
        }
        return sent;
    }
}
