package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.remote.domain.Hrw;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import lombok.RequiredArgsConstructor;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.random.RandomGenerator;

/**
 * Placement policy of a pool: which session takes a waiting attempt.
 * <ul>
 *   <li>With an affinity key: the best open session by HRW(key, worker id) - level 0; after affinity-wait the three
 *   best - level 1; after twice as long any - level 2. The candidates of levels 0 and 1 are linked to their sessions
 *   (the best one as primary), so credit of a session finds them at once.</li>
 *   <li>Without one: any session; of the sessions with credit the better of two random ones by free credit (power of
 *   two choices), so the attempts spread instead of filling the first session.</li>
 *   <li>Credit of a session takes the attempts where it is the best candidate, then those where it is a candidate,
 *   then the oldest attempt any session may take (without a key, or widened to all).</li>
 * </ul>
 * Incremental: a new session is checked only against the attempts of levels 0 and 1 (does it enter their top), a
 * session that stops taking attempts relinks only the attempts linked to it - no pass over all the waiting attempts.
 * Pure state: no channels, time is a parameter.
 */
@RequiredArgsConstructor
final class Placement {
    private final RemoteSettings settings;
    private final RandomGenerator random;
    /**
     * Sessions that take attempts, in join order.
     */
    private final List<Slot> open = new ArrayList<>();
    /**
     * Attempts waiting for credit, in arrival order.
     */
    private final Map<TaskId, Waiting> waiting = new LinkedHashMap<>();
    /**
     * Attempts credit of any session takes: without an affinity key, or widened to all.
     */
    private final Set<Waiting> anyone = new LinkedHashSet<>();
    /**
     * Attempts with an affinity key at levels 0 and 1: a new session may enter their candidates.
     */
    private final Set<Waiting> narrow = new LinkedHashSet<>();

    Waiting get(TaskId taskId) {
        return waiting.get(taskId);
    }

    int size() {
        return waiting.size();
    }

    /**
     * The waiting attempts, a copy in arrival order.
     */
    List<Waiting> all() {
        return List.copyOf(waiting.values());
    }

    /**
     * A session takes attempts from now on: it becomes a candidate of the attempts whose top it enters. It has no
     * credit yet, so nothing is placed.
     */
    void open(Slot s) {
        open.add(s);
        for (Waiting w : List.copyOf(narrow)) {
            if (enters(w, s)) {
                link(w);
            }
        }
    }

    /**
     * The session takes no more attempts (closed, draining, failed): the attempts linked to it get other candidates.
     * Returns them - one of the new candidates may have credit.
     */
    List<Waiting> leave(Slot s) {
        open.remove(s);
        final Set<Waiting> linked = new LinkedHashSet<>(s.primary);
        linked.addAll(s.secondary);
        linked.forEach(this::link);
        return List.copyOf(linked);
    }

    /**
     * Starts waiting at the level of its age.
     */
    void add(Waiting w, long now) {
        waiting.put(w.taskId(), w);
        w.level = level(w, now);
        link(w);
    }

    void remove(Waiting w) {
        if (waiting.remove(w.taskId(), w)) {
            unlink(w);
        }
    }

    /**
     * The attempt is old enough for the next level: more candidates. {@code false} - the same level.
     */
    boolean widen(Waiting w, long now) {
        final int level = level(w, now);
        if (level <= w.level) {
            return false;
        }
        w.level = level;
        link(w);
        return true;
    }

    /**
     * A session with credit to send the attempt to now; {@code null} - none of its candidates has credit.
     */
    Slot choose(Waiting w) {
        if (w.keyed() && w.level < 2) {
            return w.candidates.stream().filter(s -> s.usable() > 0).findFirst().orElse(null);
        }
        final List<Slot> withCredit = open.stream().filter(s -> s.usable() > 0).toList();
        if (withCredit.isEmpty()) {
            return null;
        }
        if (w.keyed()) {
            Slot best = null;
            for (Slot s : withCredit) {
                if (best == null || Long.compareUnsigned(Hrw.score(w.key, s.workerId()), Hrw.score(w.key, best.workerId())) > 0) {
                    best = s;
                }
            }
            return best;
        }
        if (withCredit.size() == 1) {
            return withCredit.getFirst();
        }
        final int first = random.nextInt(withCredit.size());
        final int second = (first + 1 + random.nextInt(withCredit.size() - 1)) % withCredit.size();
        final Slot a = withCredit.get(first);
        final Slot b = withCredit.get(second);
        return a.usable() >= b.usable()
            ? a
            : b;
    }

    /**
     * The next attempt for credit of the session: where it is the best candidate, then a candidate, then the oldest any
     * session may take; {@code null} - none.
     */
    Waiting next(Slot s) {
        Waiting w = first(s.primary);
        if (w == null) {
            w = first(s.secondary);
        }
        if (w == null) {
            w = first(anyone);
        }
        return w;
    }

    void clear() {
        waiting.values().forEach(this::unlink);
        waiting.clear();
        open.clear();
    }

    /**
     * Widening level: 0 - the best by HRW, 1 - the three best, 2 - all; without a key always all.
     */
    private int level(Waiting w, long now) {
        if (!w.keyed()) {
            return 2;
        }
        final long age = now - w.since;
        final long wait = settings.affinityWait().toMillis();
        return age >= 2 * wait
            ? 2
            : age >= wait
                ? 1
                : 0;
    }

    /**
     * Links the attempt to its candidates by its level.
     */
    private void link(Waiting w) {
        unlink(w);
        if (w.level >= 2) {
            anyone.add(w);
            return;
        }
        narrow.add(w);
        w.candidates = top(w.key, width(w));
        for (int i = 0; i < w.candidates.size(); i++) {
            final Slot s = w.candidates.get(i);
            (i == 0 ? s.primary : s.secondary).add(w);
        }
    }

    private void unlink(Waiting w) {
        for (Slot s : w.candidates) {
            s.primary.remove(w);
            s.secondary.remove(w);
        }
        w.candidates = List.of();
        anyone.remove(w);
        narrow.remove(w);
    }

    /**
     * The new session belongs to the top of the attempt: fewer candidates than its level wants, or a better score than
     * the worst of them.
     */
    private boolean enters(Waiting w, Slot s) {
        if (!s.open()) {
            return false;
        }
        if (w.candidates.size() < width(w)) {
            return true;
        }
        final long score = Hrw.score(w.key, s.workerId());
        return Long.compareUnsigned(score, Hrw.score(w.key, w.candidates.getLast().workerId())) > 0;
    }

    /**
     * The {@code n} open sessions with the highest score for the key, the best first.
     */
    private List<Slot> top(String key, int n) {
        final List<Slot> best = new ArrayList<>(n + 1);
        final List<Long> scores = new ArrayList<>(n + 1);
        for (Slot s : open) {
            if (!s.open()) {
                continue;
            }
            final long score = Hrw.score(key, s.workerId());
            int i = best.size();
            while (i > 0 && Long.compareUnsigned(score, scores.get(i - 1)) > 0) {
                i--;
            }
            if (i < n) {
                best.add(i, s);
                scores.add(i, score);
                if (best.size() > n) {
                    best.removeLast();
                    scores.removeLast();
                }
            }
        }
        return List.copyOf(best);
    }

    private static int width(Waiting w) {
        return w.level == 0
            ? 1
            : 3;
    }

    private static Waiting first(Iterable<Waiting> items) {
        final Iterator<Waiting> it = items.iterator();
        return it.hasNext()
            ? it.next()
            : null;
    }
}
