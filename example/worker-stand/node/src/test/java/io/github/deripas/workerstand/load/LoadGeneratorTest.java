package io.github.deripas.workerstand.load;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.AttemptResult;
import io.github.deripas.taskgrid.task.AttemptStatus;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.worker.Assignment;
import io.github.deripas.taskgrid.worker.AttemptCallback;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.Worker;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Partitions of the generator: one attempt in progress each, freed by its result (also through another node), by a
 * rejection or by the attempt timeout; late results.
 */
class LoadGeneratorTest {
    private static final Kind FETCH = new Kind("fetch");
    private static final Instant NOW = Instant.parse("2026-11-17T10:00:00Z");
    private static final Duration TIMEOUT = Duration.ofMinutes(2);

    private final List<Attempt> assigned = new ArrayList<>();
    private final List<CompletableFuture<Assignment>> answers = new ArrayList<>();
    private final List<String> events = new ArrayList<>();
    private final List<String> relayed = new ArrayList<>();
    private final MutableClock clock = new MutableClock(NOW);
    private Duration latency;

    @Test
    void attemptCarriesItsKindPartitionOriginAndTime() {
        final LoadGenerator.KindLoad load = new LoadGenerator.KindLoad(FETCH, 1, 3, true);
        generator(load).make(load);

        final Attempt attempt = assigned.getFirst();
        assertEquals("fetch", attempt.task().meta().get(Worker.KIND));
        assertEquals("origin-a", attempt.task().meta().get(LoadGenerator.ORIGIN));
        assertEquals(Long.toString(NOW.toEpochMilli()), attempt.task().meta().get(LoadGenerator.MADE_AT));
        final String partition = attempt.task().meta().get(LoadGenerator.PARTITION);
        assertEquals(partition, attempt.task().meta().get(Worker.AFFINITY_KEY), "the partition is the affinity key");
        assertEquals(1, attempt.number());
    }

    @Test
    void withoutAffinityNoAffinityKey() {
        final LoadGenerator.KindLoad load = new LoadGenerator.KindLoad(FETCH, 1, 3, false);
        generator(load).make(load);

        assertNull(assigned.getFirst().task().meta().get(Worker.AFFINITY_KEY));
    }

    /**
     * One partition: the next attempt only after the result of the previous one, measured from the attempt made.
     */
    @Test
    void aPartitionHasOneAttemptInProgress() {
        final LoadGenerator.KindLoad load = new LoadGenerator.KindLoad(FETCH, 1, 1, false);
        final LoadGenerator generator = generator(load);
        generator.make(load);
        answers.getFirst().complete(new Assignment.Accepted());
        generator.make(load);
        assertEquals(1, assigned.size());
        assertEquals(List.of("accepted", "skipped"), events);

        clock.advance(Duration.ofMillis(400));
        generator.complete(AttemptResult.done(assigned.getFirst(), Blob.of(new byte[0])));
        assertEquals(Duration.ofMillis(400), latency);
        generator.make(load);
        assertEquals(2, assigned.size());
    }

    @Test
    void aRetryFreesThePartitionAndTheLateResultIsOnlyCounted() {
        final LoadGenerator.KindLoad load = new LoadGenerator.KindLoad(FETCH, 1, 1, false);
        final LoadGenerator generator = generator(load);
        generator.make(load);
        final Attempt first = assigned.getFirst();

        generator.complete(AttemptResult.retry(first, "runner lost"));
        generator.make(load);
        generator.complete(AttemptResult.done(first, Blob.of(new byte[0])));

        assertEquals(2, assigned.size());
        assertEquals(List.of("result RETRY", "late DONE"), events);
    }

    @Test
    void aRejectionFreesThePartition() {
        final LoadGenerator.KindLoad load = new LoadGenerator.KindLoad(FETCH, 1, 1, false);
        final LoadGenerator generator = generator(load);
        generator.make(load);
        answers.getFirst().complete(new Assignment.Rejected("no kind"));
        generator.make(load);

        assertEquals(2, assigned.size());
        assertEquals(List.of("rejected"), events);
    }

    @Test
    void noResultWithinTheAttemptTimeoutFreesThePartition() {
        final LoadGenerator.KindLoad load = new LoadGenerator.KindLoad(FETCH, 1, 1, false);
        final LoadGenerator generator = generator(load);
        generator.make(load);

        clock.advance(TIMEOUT);
        generator.expire();
        generator.make(load);
        assertEquals(List.of("skipped"), events, "not over the timeout yet");

        clock.advance(Duration.ofMillis(1));
        generator.expire();
        generator.make(load);
        assertEquals(2, assigned.size());
        assertEquals(List.of("skipped", "timed-out"), events);
    }

    /**
     * A result of an attempt of another node goes to that node.
     */
    @Test
    void aResultOfAnotherOriginIsRelayed() {
        final LoadGenerator.KindLoad load = new LoadGenerator.KindLoad(FETCH, 1, 1, false);
        final LoadGenerator other = new LoadGenerator(new FakeWorker(), new Events(), (to, outcome) -> { }, "node-b", "origin-b",
            TIMEOUT, List.of(load), clock);
        other.make(load);

        generator(load).complete(AttemptResult.done(assigned.getFirst(), Blob.of(new byte[0])));

        assertEquals(List.of("origin-b " + assigned.getFirst().task().id().value()), relayed);
        assertEquals(List.of(), events);
    }

    private LoadGenerator generator(LoadGenerator.KindLoad load) {
        return new LoadGenerator(new FakeWorker(), new Events(), (to, outcome) -> relayed.add(to + " " + outcome.taskId().value()),
            "node-a", "origin-a", TIMEOUT, List.of(load), clock);
    }

    private final class FakeWorker implements Worker {
        @Override
        public CompletionStage<Assignment> assign(Attempt attempt) {
            assigned.add(attempt);
            final CompletableFuture<Assignment> answer = new CompletableFuture<>();
            answers.add(answer);
            return answer;
        }

        @Override
        public void onComplete(AttemptCallback callback) {
        }
    }

    private final class Events implements LoadEvents {
        @Override
        public void accepted(Kind kind) {
            events.add("accepted");
        }

        @Override
        public void rejected(Kind kind, String reason) {
            events.add("rejected");
        }

        @Override
        public void skipped(Kind kind) {
            events.add("skipped");
        }

        @Override
        public void result(
            Kind kind,
            AttemptStatus status,
            Duration latency
        ) {
            events.add("result " + status);
            LoadGeneratorTest.this.latency = latency;
        }

        @Override
        public void late(Kind kind, AttemptStatus status) {
            events.add("late " + status);
        }

        @Override
        public void timedOut(Kind kind) {
            events.add("timed-out");
        }
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
