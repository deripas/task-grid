package io.github.deripas.taskgrid.worker.remote.pool;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.worker.remote.domain.WorkerId;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The attempts given to runner processes: kept across sessions, fenced when the process is gone, expired after their
 * window - at once without a session, after one more window with a live session.
 */
class LedgerTest {
    private static final long UNTIL = 1_000;
    private static final long GRACE = 500;
    private static final WorkerId W1 = new WorkerId("w1");

    private final Ledger ledger = new Ledger(GRACE);

    @Test
    void attemptOfAProcessWithoutSessionExpiresAtItsWindow() {
        final Member m = ledger.admit(W1, "i1");
        ledger.sent(m, attempt("t1"), UNTIL);
        ledger.lost(m);

        assertTrue(ledger.expire(UNTIL - 1).isEmpty());
        assertEquals(List.of("t1 no session of w1"), expired(UNTIL));
        assertFalse(ledger.knows(W1), "nothing left: forgotten");
    }

    @Test
    void attemptOfALiveSessionExpiresOneGraceLater() {
        final Member m = ledger.admit(W1, "i1");
        m.session = new Slot("s1", m, 1, null);
        ledger.sent(m, attempt("t1"), UNTIL);

        assertTrue(ledger.expire(UNTIL + GRACE - 1).isEmpty());
        assertEquals(List.of("t1 result of w1 not heard"), expired(UNTIL + GRACE));
        assertTrue(ledger.knows(W1), "the session stays");
        assertEquals(0, ledger.busy());
    }

    @Test
    void attemptsOfAGoneProcessAreFencedUntilTheirWindow() {
        final Member m = ledger.admit(W1, "i1");
        ledger.sent(m, attempt("t1"), UNTIL);
        ledger.sent(m, attempt("t2"), UNTIL);
        ledger.fence(m, "restarted");
        assertFalse(ledger.knows(W1));
        assertEquals(2, ledger.fenced());

        assertNotNull(ledger.take(W1, new TaskId("t1"), 1), "a result of the gone process ends the wait");
        assertEquals(List.of("t2 gone process"), expired(UNTIL));
        assertEquals(0, ledger.busy());
    }

    @Test
    void aProcessLostWhileDrainingIsGone() {
        final Member m = ledger.admit(W1, "i1");
        ledger.sent(m, attempt("t1"), UNTIL);
        m.draining = true;
        ledger.lost(m);

        assertFalse(ledger.knows(W1));
        assertEquals(1, ledger.fenced());
    }

    @Test
    void resultOfAnotherNumberIsNotKnown() {
        final Member m = ledger.admit(W1, "i1");
        ledger.sent(m, attempt("t1"), UNTIL);

        assertNull(ledger.take(W1, new TaskId("t1"), 2));
        assertNull(ledger.take(new WorkerId("w2"), new TaskId("t1"), 1));
        assertEquals(1, ledger.busy());
    }

    private List<String> expired(long now) {
        return ledger.expire(now).stream().map(e -> e.attempt().task().id().value() + " " + e.reason()).toList();
    }

    private static Attempt attempt(String taskId) {
        return new Attempt(new Task(new TaskId(taskId), Blob.of(new byte[0]), Map.of("kind", "k")), 1);
    }
}
