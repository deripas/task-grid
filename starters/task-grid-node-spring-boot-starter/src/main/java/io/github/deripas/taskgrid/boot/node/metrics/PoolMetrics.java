package io.github.deripas.taskgrid.boot.node.metrics;

import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.remote.domain.Load;
import io.github.deripas.taskgrid.worker.remote.port.PoolLoad;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.MeterBinder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.ToDoubleFunction;

/**
 * Load of the worker pools by kind, the signals for autoscaling the pools (KEDA):
 * <ul>
 *   <li>{@code task_grid_worker_waiting} - attempts waiting for a free slot: tasks stand idle because the pool is too
 *   small; for latency-bound pools any value above zero means scale up;</li>
 *   <li>{@code task_grid_worker_busy} / {@code task_grid_worker_capacity} - utilization: throughput-bound pools keep
 *   it at a target (e.g. 80%).</li>
 * </ul>
 * Values are read at scrape time; the set of kinds is refreshed by a thread of its own every second (no scheduling of
 * the application needed), a new kind appears within a second.
 */
@Slf4j
@RequiredArgsConstructor
public final class PoolMetrics implements MeterBinder, AutoCloseable {
    private static final String KIND = "kind";
    private static final long REFRESH_MILLIS = 1000;

    private final PoolLoad worker;
    private MultiGauge waiting;
    private MultiGauge busy;
    private MultiGauge capacity;
    private Set<Kind> kinds = Set.of();
    private ScheduledExecutorService refresher;

    @Override
    public synchronized void bindTo(MeterRegistry registry) {
        waiting = MultiGauge.builder("task.grid.worker.waiting")
            .description("Attempts waiting for a free slot of a handler")
            .register(registry);
        busy = MultiGauge.builder("task.grid.worker.busy")
            .description("Attempts in progress in the handlers")
            .register(registry);
        capacity = MultiGauge.builder("task.grid.worker.capacity")
            .description("Slots of the connected handlers: the share of this node")
            .register(registry);
        kinds = Set.of();
        refresh();
        if (refresher == null) {
            refresher = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("task-grid-pool-metrics").factory());
            refresher.scheduleWithFixedDelay(this::refreshQuietly, REFRESH_MILLIS, REFRESH_MILLIS, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Registers the kinds that appeared since the last call.
     */
    public synchronized void refresh() {
        final Set<Kind> current = worker.load().keySet();
        if (waiting == null || current.equals(kinds)) {
            return;
        }
        kinds = Set.copyOf(current);
        register(waiting, Load::waiting);
        register(busy, Load::busy);
        register(capacity, Load::capacity);
    }

    @Override
    public synchronized void close() {
        if (refresher != null) {
            refresher.shutdownNow();
            refresher = null;
        }
    }

    /**
     * A failure does not stop the next refreshes.
     */
    private void refreshQuietly() {
        try {
            refresh();
        } catch (RuntimeException e) {
            log.warn("Pool metrics not refreshed", e);
        }
    }

    private void register(MultiGauge gauge, ToDoubleFunction<Load> value) {
        final List<MultiGauge.Row<?>> rows = kinds.stream()
            .<MultiGauge.Row<?>>map(kind -> MultiGauge.Row.of(Tags.of(KIND, kind.value()), worker,
                w -> value.applyAsDouble(w.load().getOrDefault(kind, Load.EMPTY))))
            .toList();
        gauge.register(rows, true);
    }
}
