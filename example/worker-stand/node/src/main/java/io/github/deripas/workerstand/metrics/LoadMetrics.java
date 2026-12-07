package io.github.deripas.workerstand.metrics;

import io.github.deripas.taskgrid.task.AttemptStatus;
import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.workerstand.load.LoadEvents;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * The generator in Micrometer, each node its own part (the sum over the nodes is the stand):
 * {@code worker_stand_attempts_total{kind,outcome}} - accepted, rejected, skipped, timed-out;
 * {@code worker_stand_results_total{kind,status}} and {@code worker_stand_latency_seconds{kind}} - the results of the
 * attempts this node made; {@code worker_stand_late_results_total{kind,status}} - results of attempts no longer in
 * progress in their partition. Every 5 s - a line per kind in the log with the counts since the last one.
 */
@Slf4j
@RequiredArgsConstructor
public final class LoadMetrics implements LoadEvents {
    private static final String KIND = "kind";

    private final MeterRegistry registry;
    private final Map<Kind, Window> windows = new ConcurrentHashMap<>();

    @Override
    public void accepted(Kind kind) {
        attempts(kind, "accepted").increment();
        window(kind).accepted.increment();
    }

    @Override
    public void rejected(Kind kind, String reason) {
        attempts(kind, "rejected").increment();
        window(kind).rejected.increment();
        log.debug("Attempt rejected: kind={} reason={}", kind, reason);
    }

    @Override
    public void skipped(Kind kind) {
        attempts(kind, "skipped").increment();
        window(kind).skipped.increment();
    }

    @Override
    public void result(
        Kind kind,
        AttemptStatus status,
        Duration latency
    ) {
        Counter.builder("worker.stand.results")
            .description("Results of the attempts this node made")
            .tags(KIND, kind.value(), "status", status.name())
            .register(registry)
            .increment();
        final Window window = window(kind);
        window.results.computeIfAbsent(status, s -> new LongAdder()).increment();
        if (latency != null) {
            Timer.builder("worker.stand.latency")
                .description("From the attempt made to its result")
                .tag(KIND, kind.value())
                .register(registry)
                .record(latency);
            window.latencyMillis.add(latency.toMillis());
        }
    }

    @Override
    public void late(Kind kind, AttemptStatus status) {
        Counter.builder("worker.stand.late.results")
            .description("Results of attempts no longer in progress in their partition")
            .tags(KIND, kind.value(), "status", status.name())
            .register(registry)
            .increment();
        window(kind).late.increment();
    }

    @Override
    public void timedOut(Kind kind) {
        attempts(kind, "timed-out").increment();
        window(kind).timedOut.increment();
    }

    /**
     * A line per kind: what happened since the last one.
     */
    @Scheduled(fixedDelay = 5000)
    public void report() {
        final Map<Kind, Window> byKind = new TreeMap<>(Comparator.comparing(Kind::value));
        byKind.putAll(windows);
        byKind.forEach((kind, window) -> {
            final Map<AttemptStatus, Long> results = new TreeMap<>();
            window.results.forEach((status, count) -> results.put(status, count.sumThenReset()));
            final long count = results.values().stream().mapToLong(Long::longValue).sum();
            final long latency = window.latencyMillis.sumThenReset();
            log.info("Load {}: accepted={} rejected={} skipped={} results={} late={} timed-out={} mean-latency={}ms",
                kind.value(), window.accepted.sumThenReset(), window.rejected.sumThenReset(), window.skipped.sumThenReset(),
                results, window.late.sumThenReset(), window.timedOut.sumThenReset(), count == 0 ? 0 : latency / count);
        });
    }

    private Counter attempts(Kind kind, String outcome) {
        return Counter.builder("worker.stand.attempts")
            .description("Attempts this node made, by what the worker did with them")
            .tags(KIND, kind.value(), "outcome", outcome)
            .register(registry);
    }

    private Window window(Kind kind) {
        return windows.computeIfAbsent(kind, k -> new Window());
    }

    /**
     * Counts since the last report.
     */
    private static final class Window {
        private final LongAdder accepted = new LongAdder();
        private final LongAdder rejected = new LongAdder();
        private final LongAdder skipped = new LongAdder();
        private final LongAdder late = new LongAdder();
        private final LongAdder timedOut = new LongAdder();
        private final Map<AttemptStatus, LongAdder> results = new ConcurrentHashMap<>();
        private final LongAdder latencyMillis = new LongAdder();
    }
}
