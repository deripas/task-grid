package io.github.deripas.taskgrid.boot.node.metrics;

import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.remote.domain.Load;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Gauges of a kind appear once the node has seen the kind - by the refresher of the metrics, without scheduling of the
 * application; values are read from the load at scrape time.
 */
class PoolMetricsTest {
    private final AtomicReference<Map<Kind, Load>> load = new AtomicReference<>(Map.of());
    private final MeterRegistry registry = new SimpleMeterRegistry();
    private final PoolMetrics metrics = new PoolMetrics(load::get);

    @AfterEach
    void close() {
        metrics.close();
    }

    @Test
    void newKindGetsItsGauges() {
        metrics.bindTo(registry);
        load.set(Map.of(new Kind("fetch"), new Load(1, 2, 4)));
        metrics.refresh();

        assertEquals(1.0, registry.get("task.grid.worker.waiting").tag("kind", "fetch").gauge().value());
        assertEquals(2.0, registry.get("task.grid.worker.busy").tag("kind", "fetch").gauge().value());
        assertEquals(4.0, registry.get("task.grid.worker.capacity").tag("kind", "fetch").gauge().value());

        load.set(Map.of(new Kind("fetch"), new Load(0, 0, 4)));
        assertEquals(0.0, registry.get("task.grid.worker.waiting").tag("kind", "fetch").gauge().value(), "read at scrape time");
    }

    @Test
    void newKindIsRegisteredByTheRefresher() throws InterruptedException {
        metrics.bindTo(registry);
        load.set(Map.of(new Kind("js"), new Load(3, 0, 1)));

        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (registry.find("task.grid.worker.waiting").tag("kind", "js").gauge() == null) {
            assertTrue(System.nanoTime() < deadline, "the kind is not registered within 5s");
            Thread.sleep(50);
        }
        assertEquals(3.0, registry.get("task.grid.worker.waiting").tag("kind", "js").gauge().value());
    }
}
