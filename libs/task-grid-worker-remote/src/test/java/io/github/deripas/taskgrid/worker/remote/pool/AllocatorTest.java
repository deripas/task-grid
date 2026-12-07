package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.AttemptStatus;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.Assignment;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.Worker;
import io.github.deripas.taskgrid.worker.remote.domain.AttemptBounds;
import io.github.deripas.taskgrid.worker.remote.domain.Hrw;
import io.github.deripas.taskgrid.worker.remote.domain.InlinePayload;
import io.github.deripas.taskgrid.worker.remote.domain.Load;
import io.github.deripas.taskgrid.worker.remote.domain.RunnerHello;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import io.github.deripas.taskgrid.worker.remote.port.SessionChannel;
import io.github.deripas.taskgrid.worker.remote.settings.Fence;
import io.github.deripas.taskgrid.worker.remote.settings.RemoteSettings;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Distribution of attempts of one kind: credit, HRW affinity and its widening, attempts without a key spread over the
 * runners, attempts of lost, superseded and restarted runners - never given out again before their window is over,
 * results lost on the way from a live runner, failed writes and writes that throw, not started attempts, attempts
 * offered by another pool and given back, duplicates of a task, payloads that cannot go to a runner, the load, a moved
 * session, a closed pool. The state machine without an engine: time is a parameter.
 */
class AllocatorTest {
    private static final long T0 = 1_000_000;
    private static final Kind KIND = new Kind("k");
    private static final RemoteSettings SETTINGS = new RemoteSettings(
        Duration.ofMillis(10), Duration.ofMillis(150), Duration.ofMillis(20), Duration.ofSeconds(2), Duration.ofMillis(300),
        new Fence(Duration.ofMillis(300), Duration.ofMillis(100), Duration.ofMillis(400), Map.of(), Duration.ofMillis(100)));
    private static final long WINDOW = SETTINGS.fence().window(KIND).toMillis();

    private final List<AttemptResult> retried = new ArrayList<>();
    private final Allocator allocator = new Allocator(KIND, SETTINGS, result -> {
        retried.add(result);
        return CompletableFuture.completedFuture(null);
    }, new SplittableRandom(1));
    private int sessions;
    private int tasks;

    @Test
    void attemptWaitsForCredit() {
        final Runner s = join("w1", 2);
        assign(null);
        assign(null);
        assign(null);
        assertTrue(s.channel.attempts.isEmpty());

        s.credit(1);
        s.credit(2);
        assertEquals(List.of("t1", "t2"), s.taskIds());
        s.credit(2);
        assertEquals(List.of("t1", "t2"), s.taskIds(), "the same limit again is no new credit");
    }

    @Test
    void creditWithoutAttemptsWaitsForThem() {
        final Runner s = join("w1", 4);
        s.credit(3);

        assign(null);
        assign(null);
        assertEquals(List.of("t1", "t2"), s.taskIds());
    }

    @Test
    void affinityKeyGoesOnlyToThePreferredRunner() {
        final List<Runner> runners = List.of(join("w1", 10), join("w2", 10), join("w3", 10));
        final String preferred = best("same-key", "w1", "w2", "w3");
        for (Runner s : runners) {
            if (!s.workerId.equals(preferred)) {
                s.credit(10);
            }
        }

        for (int i = 0; i < 3; i++) {
            assign("same-key");
        }
        runners.forEach(s -> assertTrue(s.channel.attempts.isEmpty(), "before affinity-wait only " + preferred));
        final Runner top = runners.stream().filter(s -> s.workerId.equals(preferred)).findFirst().orElseThrow();
        top.credit(3);
        assertEquals(3, top.channel.attempts.size());
    }

    @Test
    void affinityKeyWidensToOtherRunnersAfterWait() {
        final Runner w1 = join("w1", 1);
        final Runner w2 = join("w2", 1);
        w2.credit(1);
        assign(keyPreferring("w1", "w1", "w2"));

        final long wait = SETTINGS.affinityWait().toMillis();
        allocator.tick(T0 + wait - 1);
        assertTrue(w2.channel.attempts.isEmpty());
        allocator.tick(T0 + wait); // no credit from w1: w2 is a candidate too
        assertEquals(List.of("t1"), w2.taskIds());
        assertTrue(w1.channel.attempts.isEmpty());
    }

    /**
     * Without a key the attempts spread over the runners with credit (the better of two random ones by free credit), not
     * into the first session that has credit.
     */
    @Test
    void attemptsWithoutAKeySpreadOverTheRunners() {
        final List<Runner> runners = List.of(join("w1", 10), join("w2", 10), join("w3", 10));
        runners.forEach(s -> s.credit(10));
        for (int i = 0; i < 12; i++) {
            assign(null);
        }
        runners.forEach(s -> assertTrue(s.taskIds().size() >= 3, s.workerId + " got " + s.taskIds()));
    }

    @Test
    void withoutAffinityKeyCreditOfAnyRunnerIsTaken() {
        final List<Runner> runners = List.of(join("w1", 1), join("w2", 1), join("w3", 1));
        assign(null);

        runners.getLast().credit(1);
        assertEquals(List.of("t1"), runners.getLast().taskIds());
    }

    @Test
    void sentAttemptIsAcceptedWithWholeMeta() {
        final Runner s = join("w1", 1);
        final CompletableFuture<Assignment> reply = assign("x");
        s.credit(1);
        assertEquals(new Assignment.Accepted(), reply.join());
        assertEquals(Map.of("kind", "k", Worker.AFFINITY_KEY, "x"), s.channel.attempts.getFirst().task().meta());
        assertEquals(new AttemptBounds(100, 400), s.channel.bounds.getFirst(), "the bounds of the kind go with it");
    }

    /**
     * A limit far above the capacity is not credit for more attempts than slots.
     */
    @Test
    void creditIsNeverAboveTheCapacity() {
        final Runner s = join("w1", 2);
        s.credit(Long.MAX_VALUE);
        assertEquals(2, allocator.free());
        assertEquals(new Load(0, 0, 2), load());
    }

    @Test
    void attemptThatCannotGoToARunnerIsRejected() {
        final Runner s = join("w1", 1);
        s.credit(1);
        final CompletableFuture<Assignment> reply = new CompletableFuture<>();
        allocator.assign(new Attempt(new Task(new TaskId("ref"), new Blob.Ref("s3://b/k", 1, "sha", null), Map.of("kind", "k")), 1),
            reply, T0);

        assertEquals(new Assignment.Rejected(InlinePayload.REQUIRED), reply.join());
        assertTrue(s.channel.attempts.isEmpty());
    }

    /**
     * The channel throws on an attempt: that attempt is rejected, the session and the other attempts go on.
     */
    @Test
    void writeThatThrowsRejectsOnlyThatAttempt() {
        final Runner s = join("w1", 2);
        s.channel.poison = "t1";
        final CompletableFuture<Assignment> poisoned = assign(null);
        final CompletableFuture<Assignment> fine = assign(null);
        s.credit(2);

        assertInstanceOf(Assignment.Rejected.class, poisoned.join());
        assertEquals(new Assignment.Accepted(), fine.join());
        assertEquals(List.of("t2"), s.taskIds());
        assertFalse(s.channel.closed);
        assertEquals(new Load(0, 1, 2), load());
    }

    /**
     * One waiting attempt per task: a newer attempt of the queue supersedes the waiting one (accepted, dropped); the same
     * or an older one is accepted and dropped itself. Only one goes to the runner.
     */
    @Test
    void oneWaitingAttemptPerTask() {
        final Task task = new Task(new TaskId("t"), Blob.of(new byte[0]), Map.of("kind", "k"));
        final CompletableFuture<Assignment> first = assignAttempt(new Attempt(task, 1));
        final CompletableFuture<Assignment> second = assignAttempt(new Attempt(task, 2));
        assertEquals(new Assignment.Accepted(), first.join(), "superseded");
        final CompletableFuture<Assignment> duplicate = placeAttempt(new Attempt(task, 2));
        assertEquals(new Assignment.Accepted(), duplicate.join(), "dropped");
        final CompletableFuture<Assignment> older = assignAttempt(new Attempt(task, 1));
        assertEquals(new Assignment.Accepted(), older.join(), "dropped");
        assertEquals(new Load(1, 0, 0), load());

        final Runner s = join("w1", 3);
        s.credit(3);
        assertEquals(List.of(2), s.channel.attempts.stream().map(Attempt::number).toList());
        assertEquals(new Assignment.Accepted(), second.join());
    }

    /**
     * The result of an attempt of a live session never came (a relay dropped, a result rejected): the attempt does not
     * stay busy for the life of the session - after its window and one more it goes to the queue as RETRY.
     */
    @Test
    void attemptOfALiveSessionWithoutAResultIsRetriedAfterTwoWindows() {
        final Runner s = join("w1", 1);
        assign(null);
        s.credit(1);

        allocator.tick(T0 + 2 * WINDOW - 1);
        assertEquals(new Load(0, 1, 1), load());
        allocator.tick(T0 + 2 * WINDOW);
        assertEquals(List.of("t1#1 RETRY"), retried());
        assertEquals(new Load(0, 0, 1), load());
        assertFalse(allocator.completed(new WorkerId("w1"), new TaskId("t1"), 1), "a late result is not known any more");
    }

    @Test
    void drainingSessionEndsWhenItsLastAttemptExpires() {
        final Runner s = join("w1", 1);
        assign(null);
        s.credit(1);
        allocator.drain(s.channel.sessionId, T0);

        allocator.tick(T0 + 2 * WINDOW);
        assertEquals(List.of("t1#1 RETRY"), retried());
        assertTrue(s.channel.closed);
        assertEquals(0, allocator.sessions());
        assertTrue(allocator.idle());
    }

    @Test
    void idleWithoutSessionsWaitingAndAttemptsInProgress() {
        assertTrue(allocator.idle());
        final Runner s = join("w1", 1);
        assertFalse(allocator.idle());
        assign(null);
        s.credit(1);
        allocator.leave(s.channel.sessionId, "broken", T0);
        assertFalse(allocator.idle(), "an attempt in progress");
        allocator.completed(new WorkerId("w1"), new TaskId("t1"), 1);
        assertTrue(allocator.idle());
    }

    @Test
    void failedSendClosesSessionAndGoesToAnotherRunner() {
        final Runner broken = join("w1", 1);
        final Runner ok = join("w2", 1);
        broken.channel.refuse = true;
        final CompletableFuture<Assignment> reply = assign(null);

        broken.credit(1);
        assertTrue(broken.channel.closed);
        assertEquals(1, allocator.sessions());
        assertFalse(reply.isDone());

        ok.credit(1);
        assertEquals(List.of("t1"), ok.taskIds());
        assertEquals(new Assignment.Accepted(), reply.join());
    }

    /**
     * The session broke and the runner did not come back: the runner may still run its attempt (the link is broken,
     * not the process), and its result may have reached the queue through another node - the attempt is unknown. When
     * its window is over it goes to the queue as RETRY (ignored there when not current), not to another runner.
     */
    @Test
    void attemptsOfALostRunnerAreRetriedAfterTheirWindow() {
        final Runner s = join("w1", 2);
        assign(null);
        assign(null);
        s.credit(2);
        allocator.completed(new WorkerId("w1"), new TaskId("t1"), 1);

        allocator.leave(s.channel.sessionId, "broken", T0);
        final Runner early = join("w3", 1);
        early.credit(1);
        allocator.tick(T0 + WINDOW - 1);
        assertTrue(early.channel.attempts.isEmpty(), "may still run at the lost runner");
        allocator.drain(early.channel.sessionId, T0);
        assertEquals(new Load(0, 1, 0), load(), "waits for the runner to reconnect");

        allocator.tick(T0 + WINDOW);
        assertEquals(new Load(0, 0, 0), load());
        assertEquals(List.of("t2#1 RETRY"), retried());
        final Runner other = join("w2", 1);
        other.credit(1);
        assertTrue(other.taskIds().isEmpty(), "not given out in the pool");
    }

    @Test
    void runnerThatReconnectsKeepsItsAttempts() {
        final Runner s = join("w1", 1);
        assign(null);
        s.credit(1);
        allocator.leave(s.channel.sessionId, "broken", T0);

        join("w1", 1);
        allocator.tick(T0 + WINDOW + 1);
        assertEquals(new Load(0, 1, 1), load());
        allocator.completed(new WorkerId("w1"), new TaskId("t1"), 1);
        assertEquals(new Load(0, 0, 1), load());
    }

    /**
     * The same worker id with another instance id: the process was restarted (killed) and lost its attempts, but the
     * handler calls it started may outlive it - the attempts go to the queue as RETRY when their window is over.
     */
    @Test
    void attemptsOfARestartedRunnerAreRetriedAfterTheirWindow() {
        final Runner old = join("w1", "i1", 1);
        assign(null);
        old.credit(1);

        final Runner fresh = join("w1", "i2", 1);
        assertTrue(old.channel.closed);
        fresh.credit(1);
        assertTrue(fresh.taskIds().isEmpty(), "may still run in the handler of the old process");
        assertEquals(new Load(0, 1, 1), load());

        allocator.tick(T0 + WINDOW - 1);
        assertTrue(retried.isEmpty(), "may still run: " + retried);
        allocator.tick(T0 + WINDOW);
        assertEquals(List.of("t1#1 RETRY"), retried());
        assertTrue(fresh.taskIds().isEmpty(), "not given out in the pool");
    }

    @Test
    void resultOfARestartedProcessEndsTheWaitForItsWindow() {
        final Runner old = join("w1", "i1", 1);
        assign(null);
        old.credit(1);
        final Runner fresh = join("w1", "i2", 1);
        fresh.credit(1);

        allocator.completed(new WorkerId("w1"), new TaskId("t1"), 1);
        allocator.tick(T0 + WINDOW);
        assertTrue(fresh.taskIds().isEmpty(), "done, nothing to give out");
        assertEquals(new Load(0, 0, 1), load());
    }

    /**
     * A draining runner that breaks the session (drain timeout) has abandoned its attempts: unknown, retried by the
     * queue when their window is over.
     */
    @Test
    void attemptsOfARunnerLostWhileDrainingAreRetriedAfterTheirWindow() {
        final Runner s = join("w1", 1);
        assign(null);
        s.credit(1);
        allocator.drain(s.channel.sessionId, T0);

        allocator.leave(s.channel.sessionId, "drain timeout", T0);
        assertEquals(new Load(0, 1, 0), load());
        allocator.tick(T0 + WINDOW);
        assertEquals(new Load(0, 0, 0), load());
        assertEquals(List.of("t1#1 RETRY"), retried());
    }

    /**
     * The runner did not call the handler: the attempt goes to a runner again at once, with the same number.
     */
    @Test
    void notStartedAttemptGoesToARunnerAgain() {
        final Runner s = join("w1", 1);
        assign(null);
        s.credit(1);

        allocator.notStarted(new WorkerId("w1"), new TaskId("t1"), 1, T0);
        s.credit(2);
        assertEquals(List.of("t1", "t1"), s.taskIds());
        assertEquals(1, s.channel.attempts.getLast().number());
        assertTrue(retried.isEmpty(), "nothing goes to the queue: " + retried);
    }

    /**
     * A not started attempt that then cannot be written (the channel throws) goes to the queue as a RETRY at once: the
     * queue took it long ago and listens for its result only.
     */
    @Test
    void notStartedAttemptThatCannotBeSentAgainIsRetried() {
        final Runner s = join("w1", 1);
        assign(null);
        s.credit(1);

        s.channel.poison = "t1";
        allocator.notStarted(new WorkerId("w1"), new TaskId("t1"), 1, T0);
        s.credit(2);
        assertEquals(List.of("t1#1 RETRY"), retried());
    }

    /**
     * The pool does not know the attempt: nothing is retried, the engine may pass it to another pool.
     */
    @Test
    void unknownAttemptNotStartedIsNotKnown() {
        final Runner s = join("w1", 1);
        assertFalse(allocator.notStarted(new WorkerId("w1"), new TaskId("t9"), 1, T0));
        assertFalse(allocator.completed(new WorkerId("w1"), new TaskId("t9"), 1));

        s.credit(1);
        assertTrue(s.channel.attempts.isEmpty());
        assertTrue(retried.isEmpty(), "nothing goes to the queue: " + retried);
    }

    /**
     * An attempt offered by another pool is sent when credit comes, as one of the queue.
     */
    @Test
    void offeredAttemptIsAcceptedWhenSent() {
        final Runner s = join("w1", 1);
        final CompletableFuture<Assignment> reply = place(null);
        assertFalse(reply.isDone());

        s.credit(1);
        assertEquals(new Assignment.Accepted(), reply.join());
        assertEquals(List.of("t1"), s.taskIds());
    }

    /**
     * No credit within the time to widen to all the sessions plus place-wait: given back, not written, no RETRY.
     */
    @Test
    void offeredAttemptIsGivenBackWithoutCredit() {
        final Runner s = join("w1", 1);
        final CompletableFuture<Assignment> unkeyed = place(null);
        final CompletableFuture<Assignment> keyed = place("x");
        final long spread = SETTINGS.spreadWait().plus(SETTINGS.placeWait()).toMillis();
        final long affinity = SETTINGS.affinityWait().multipliedBy(2).plus(SETTINGS.placeWait()).toMillis();

        allocator.tick(T0 + spread);
        assertFalse(unkeyed.isDone());
        allocator.tick(T0 + spread + 1);
        assertInstanceOf(Assignment.Rejected.class, unkeyed.join());
        allocator.tick(T0 + affinity + 1);
        assertInstanceOf(Assignment.Rejected.class, keyed.join());

        s.credit(1);
        assertTrue(s.channel.attempts.isEmpty(), "given back, not here any more");
        assertTrue(retried.isEmpty(), "nothing goes to the queue: " + retried);
        assertEquals(new Load(0, 0, 1), allocator.load());
    }

    /**
     * The node stops: waiting attempts of the queue are retried, offered ones given back, the sessions closed.
     */
    @Test
    void closedPoolRetriesGivesBackAndClosesSessions() {
        final Runner s = join("w1", 1);
        final CompletableFuture<Assignment> own = assign(null);
        final CompletableFuture<Assignment> offered = place(null);
        allocator.close("node stops");

        assertEquals(new Assignment.Accepted(), own.join());
        assertInstanceOf(Assignment.Rejected.class, offered.join());
        assertTrue(s.channel.closed);
        assertEquals(List.of("node stops"), retried.stream().map(AttemptResult::error).toList());
        assertEquals(0, allocator.sessions());
    }

    /**
     * What the directory gets: the open sessions and free credit minus the waiting attempts.
     */
    @Test
    void openSessionsAndFreeCredit() {
        final Runner a = join("w1", 2);
        final Runner b = join("w2", 3);
        a.credit(2);
        assertEquals(Map.of(new WorkerId("w1"), 2, new WorkerId("w2"), 3), allocator.openSessions());
        assertEquals(2, allocator.free());

        assign(null);
        assign(null);
        assign(null);
        assertEquals(-1, allocator.free(), "one more waiting than credit");
        allocator.drain(b.channel.sessionId, T0);
        assertEquals(Map.of(new WorkerId("w1"), 2), allocator.openSessions());
    }

    /**
     * Balance: the session with the fewest attempts in progress moves away.
     */
    @Test
    void theIdlestSessionMoves() {
        final Runner busy = join("w1", 1);
        final Runner idle = join("w2", 1);
        assign(null);
        busy.credit(1);
        assertEquals(List.of("t1"), busy.taskIds());

        assertTrue(allocator.moveIdlest(T0));
        assertTrue(idle.channel.moved);
        assertFalse(busy.channel.closed);
        assertEquals(1, allocator.sessions());
    }

    @Test
    void drainingSessionGetsNoAttemptsAndEndsWithItsLastResult() {
        final Runner draining = join("w1", 2);
        assign(null);
        draining.credit(2);
        assertEquals(List.of("t1"), draining.taskIds());

        allocator.drain(draining.channel.sessionId, T0);
        assign(null);
        assertEquals(List.of("t1"), draining.taskIds(), "credit of a draining session is not used");
        assertFalse(draining.channel.closed);
        assertEquals(1, allocator.sessions());

        allocator.completed(new WorkerId("w1"), new TaskId("t1"), 1);
        assertTrue(draining.channel.closed);
        assertEquals(0, allocator.sessions());
        assertTrue(retried.isEmpty(), "nothing to retry: " + retried);
    }

    @Test
    void idleSessionEndsAtOnceOnDrain() {
        final Runner s = join("w1", 1);
        allocator.drain(s.channel.sessionId, T0);
        assertTrue(s.channel.closed);
        assertEquals(0, allocator.sessions());
    }

    @Test
    void newSessionOfSameWorkerSupersedesPrevious() {
        final Runner old = join("w1", 1);
        assign(null);
        old.credit(1);

        final Runner fresh = join("w1", 1);
        assertTrue(old.channel.closed, "superseded");
        assertFalse(fresh.channel.closed);
        assertEquals(1, allocator.sessions());
        assertTrue(retried.isEmpty(), "the attempt stays in progress: " + retried);

        allocator.completed(new WorkerId("w1"), new TaskId("t1"), 1); // received in the old session, completed in the new one
        assertEquals(new Load(0, 0, 1), load());
    }

    @Test
    void resultOfAnotherAttemptDoesNotClearAttemptInProgress() {
        final Runner s = join("w1", 1);
        assign(null);
        s.credit(1);
        allocator.completed(new WorkerId("w1"), new TaskId("t1"), 2);

        assertEquals(new Load(0, 1, 1), load());
    }

    /**
     * No runner of the kind for too long: the attempt counts as a technical failure, the queue retries it.
     */
    @Test
    void retriedAfterAssignTimeout() {
        final CompletableFuture<Assignment> reply = assign(null);
        allocator.tick(T0 + SETTINGS.assignTimeout().toMillis());
        assertFalse(reply.isDone());
        allocator.tick(T0 + SETTINGS.assignTimeout().toMillis() + 1);
        assertInstanceOf(Assignment.Accepted.class, reply.join());
        assertEquals(AttemptStatus.RETRY, retried.getFirst().status());
        assertEquals(new Load(0, 0, 0), load());
    }

    @Test
    void loadCountsWaitingBusyAndCapacity() {
        final Runner a = join("w1", 2);
        join("w2", 3);
        assign(null);
        assign(null);
        assign(null);
        assertEquals(new Load(3, 0, 5), load());

        a.credit(2);
        assertEquals(new Load(1, 2, 5), load());

        allocator.completed(new WorkerId("w1"), new TaskId(a.taskIds().getFirst()), 1);
        assertEquals(new Load(1, 1, 5), load());
    }

    /**
     * The moved process keeps its attempts in progress: they wait for it to connect to another node, as after a break.
     */
    @Test
    void movedRunnerKeepsItsAttemptsWhenItComesBack() {
        final Runner first = join("w1", 1);
        final Runner second = join("w2", 1);
        assign(null);
        assign(null);
        first.credit(1);
        second.credit(1);

        assertTrue(allocator.moveIdlest(T0));
        allocator.tick(T0 + WINDOW - 1);
        assertEquals(new Load(0, 2, 1), load(), "waits for the moved runner");
        final String moved = first.channel.moved
            ? "w1"
            : "w2";
        join(moved, 1);
        allocator.tick(T0 + WINDOW + 1);
        assertEquals(new Load(0, 2, 2), load());
        assertTrue(retried.isEmpty(), "nothing goes to the queue: " + retried);
    }

    /**
     * What went to the queue: task#attempt status.
     */
    private List<String> retried() {
        return retried.stream().map(r -> r.taskId().value() + "#" + r.attempt() + " " + r.status()).toList();
    }

    private Load load() {
        return allocator.load();
    }

    private Runner join(String workerId, int capacity) {
        return join(workerId, "i-" + workerId, capacity);
    }

    private Runner join(
        String workerId,
        String instanceId,
        int capacity
    ) {
        final Channel channel = new Channel("s" + (++sessions));
        allocator.join(channel.sessionId, hello(workerId, instanceId, capacity), channel, T0);
        return new Runner(workerId, channel);
    }

    /**
     * An attempt of the queue.
     *
     * @param key affinity key, {@code null} - none
     */
    private CompletableFuture<Assignment> assign(String key) {
        return assignAttempt(attempt(key));
    }

    private CompletableFuture<Assignment> assignAttempt(Attempt attempt) {
        final CompletableFuture<Assignment> reply = new CompletableFuture<>();
        allocator.assign(attempt, reply, T0);
        return reply;
    }

    /**
     * An attempt offered by another pool.
     *
     * @param key affinity key, {@code null} - none
     */
    private CompletableFuture<Assignment> place(String key) {
        return placeAttempt(attempt(key));
    }

    private CompletableFuture<Assignment> placeAttempt(Attempt attempt) {
        final CompletableFuture<Assignment> reply = new CompletableFuture<>();
        allocator.place(attempt, reply, T0);
        return reply;
    }

    private Attempt attempt(String key) {
        final Map<String, String> meta = key == null
            ? Map.of("kind", "k")
            : Map.of("kind", "k", Worker.AFFINITY_KEY, key);
        return new Attempt(new Task(new TaskId("t" + (++tasks)), Blob.of(new byte[0]), meta), 1);
    }

    private static RunnerHello hello(
        String workerId,
        String instanceId,
        int capacity
    ) {
        return new RunnerHello(new WorkerId(workerId), instanceId, KIND, capacity);
    }

    private static String best(String key, String... workers) {
        String best = null;
        for (String w : workers) {
            if (best == null || Long.compareUnsigned(Hrw.score(key, new WorkerId(w)), Hrw.score(key, new WorkerId(best))) > 0) {
                best = w;
            }
        }
        return best;
    }

    private static String keyPreferring(String worker, String... workers) {
        for (int i = 0; ; i++) {
            if (best("key-" + i, workers).equals(worker)) {
                return "key-" + i;
            }
        }
    }

    /**
     * A runner on the test side: what the allocator wrote to its channel, and credit on its behalf.
     */
    private final class Runner {
        final String workerId;
        final Channel channel;

        Runner(String workerId, Channel channel) {
            this.workerId = workerId;
            this.channel = channel;
        }

        void credit(long limit) {
            allocator.credited(channel.sessionId, limit, T0);
        }

        List<String> taskIds() {
            return channel.attempts.stream().map(a -> a.task().id().value()).toList();
        }
    }

    /**
     * Probe channel: refuse - attempts are not sent; poison - the attempt of this task throws; moved - asked to go to
     * another node.
     */
    private static final class Channel implements SessionChannel {
        final String sessionId;
        final List<Attempt> attempts = new ArrayList<>();
        final List<AttemptBounds> bounds = new ArrayList<>();
        boolean refuse;
        String poison;
        boolean closed;
        boolean moved;

        Channel(String sessionId) {
            this.sessionId = sessionId;
        }

        @Override
        public boolean attempt(Attempt attempt, AttemptBounds bounds) {
            if (refuse) {
                return false;
            }
            if (attempt.task().id().value().equals(poison)) {
                throw new IllegalArgumentException("poisoned");
            }
            attempts.add(attempt);
            this.bounds.add(bounds);
            return true;
        }

        @Override
        public void close() {
            closed = true;
        }

        @Override
        public void move() {
            moved = true;
            closed = true;
        }
    }
}
