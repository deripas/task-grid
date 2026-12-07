package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Attempts given to runner processes and not finished yet - the fence of a pool: an attempt written to a channel may
 * run until {@link Sent#until}, so until then it is neither given to another runner nor reported.
 * <ul>
 *   <li>A process (worker id + instance id) keeps its attempts across its sessions.</li>
 *   <li>A process gone (restarted under a new instance id, lost while draining) - its attempts are fenced: they wait
 *   apart from any process until their window is over.</li>
 *   <li>{@link #expire}: attempts whose window is over without a result. Of a process without a session or a gone
 *   one - unknown, the runner may have run them. Of a live session - the result was lost on its way to this pool
 *   (a relay dropped, a result rejected by the node); those get one more window first: a live runner delivers its
 *   result late rather than never. The caller reports them as RETRY - the queue ignores it when the attempt is not
 *   current any more.</li>
 * </ul>
 * Pure state: no channels, no callbacks, time is a parameter.
 */
@Slf4j
@RequiredArgsConstructor
final class Ledger {
    /**
     * An attempt whose window is over, with the reason for the RETRY.
     */
    record Expired(
        Attempt attempt,
        String reason
    ) {
    }

    /**
     * Added to the window of an attempt of a live session before it expires, ms.
     */
    private final long liveGrace;
    /**
     * Worker id -> runner process with attempts in progress or an open session.
     */
    private final Map<WorkerId, Member> members = new HashMap<>();
    /**
     * Attempts of processes that are gone, until their window is over.
     */
    private final Map<TaskId, Sent> fenced = new LinkedHashMap<>();

    /**
     * The process known under the worker id; {@code null} - none.
     */
    Member member(WorkerId workerId) {
        return members.get(workerId);
    }

    /**
     * A new process under the worker id; a known one must be fenced or forgotten before.
     */
    Member admit(WorkerId workerId, String instanceId) {
        final Member m = new Member(workerId, instanceId);
        members.put(workerId, m);
        return m;
    }

    /**
     * The attempt is written to a channel of the process; it may run until {@code until}.
     */
    void sent(
        Member m,
        Attempt attempt,
        long until
    ) {
        m.inProgress.put(attempt.task().id(), new Sent(attempt, until));
    }

    /**
     * The attempt is no longer in progress at the process (its result came, it was not started): removed from the
     * process or from the fenced ones; a process left without attempts and without a session is forgotten.
     * {@code null} - not known with this number.
     */
    Sent take(
        WorkerId workerId,
        TaskId taskId,
        int attempt
    ) {
        final Member m = members.get(workerId);
        final Sent sent = m == null
            ? null
            : m.inProgress.get(taskId);
        if (sent != null && sent.attempt().number() == attempt) {
            m.inProgress.remove(taskId);
            if (m.inProgress.isEmpty() && m.session == null) {
                members.remove(workerId, m);
            }
            return sent;
        }
        final Sent gone = fenced.get(taskId);
        if (gone != null && gone.attempt().number() == attempt) {
            return fenced.remove(taskId);
        }
        return null;
    }

    /**
     * The process has no session any more: nothing in progress - forgotten; draining - it is gone (it is leaving);
     * otherwise its attempts wait for it to reconnect, at most until their window is over.
     */
    void lost(Member m) {
        if (m.session != null || members.get(m.workerId) != m) {
            return;
        }
        if (m.inProgress.isEmpty()) {
            members.remove(m.workerId, m);
        } else if (m.draining) {
            fence(m, "process of " + m.workerId + " left while draining");
        }
    }

    /**
     * The process is gone: forgotten; its attempts in progress wait until their window is over.
     */
    void fence(Member m, String reason) {
        members.remove(m.workerId, m);
        if (m.inProgress.isEmpty()) {
            return;
        }
        log.info("Attempts wait for their window: reason={} attempts={}", reason, m.inProgress.size());
        fenced.putAll(m.inProgress);
        m.inProgress.clear();
    }

    /**
     * The process is done (drained): forgotten.
     */
    void forget(Member m) {
        members.remove(m.workerId, m);
    }

    /**
     * Attempts whose window is over, removed; processes left without attempts and without a session are forgotten.
     */
    List<Expired> expire(long now) {
        final List<Expired> expired = new ArrayList<>();
        final Iterator<Member> it = members.values().iterator();
        while (it.hasNext()) {
            final Member m = it.next();
            if (m.session == null) {
                expire(m.inProgress, now, 0, "no session of " + m.workerId, expired);
                if (m.inProgress.isEmpty()) {
                    it.remove();
                }
            } else {
                expire(m.inProgress, now, liveGrace, "result of " + m.workerId + " not heard", expired);
            }
        }
        expire(fenced, now, 0, "gone process", expired);
        return expired;
    }

    /**
     * Attempts in progress, also of processes without a session and gone ones.
     */
    int busy() {
        return members.values().stream().mapToInt(m -> m.inProgress.size()).sum() + fenced.size();
    }

    /**
     * Attempts of gone processes.
     */
    int fenced() {
        return fenced.size();
    }

    boolean knows(WorkerId workerId) {
        return members.containsKey(workerId);
    }

    void clear() {
        members.clear();
        fenced.clear();
    }

    private static void expire(
        Map<TaskId, Sent> attempts,
        long now,
        long grace,
        String reason,
        List<Expired> expired
    ) {
        final Iterator<Sent> it = attempts.values().iterator();
        while (it.hasNext()) {
            final Sent sent = it.next();
            if (sent.until() + grace <= now) {
                it.remove();
                expired.add(new Expired(sent.attempt(), reason));
            }
        }
    }
}
