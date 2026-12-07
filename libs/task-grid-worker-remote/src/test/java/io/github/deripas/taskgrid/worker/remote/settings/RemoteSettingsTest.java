package io.github.deripas.taskgrid.worker.remote.settings;

import io.github.deripas.taskgrid.worker.Kind;
import io.github.deripas.taskgrid.worker.remote.domain.AttemptBounds;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The fence window by kind, the longest wait of an attempt in the worker, the startup check of the attempt timeout.
 */
class RemoteSettingsTest {
    private static final Kind KIND = new Kind("k");
    private static final Fence FENCE = new Fence(Duration.ofMillis(300), Duration.ofMillis(100), Duration.ofMillis(400), Map.of(),
        Duration.ofMillis(100));
    private static final RemoteSettings SETTINGS = new RemoteSettings(
        Duration.ofMillis(10), Duration.ofMillis(150), Duration.ofMillis(20), Duration.ofSeconds(2), Duration.ofMillis(300), FENCE);

    @Test
    void windowCountsTheWayToTheRunnerItsStartAndItsCallByKind() {
        final Fence fence = FENCE.withRunWithin(new Kind("slow"), Duration.ofSeconds(30));
        assertEquals(Duration.ofMillis(900), fence.window(KIND));
        assertEquals(Duration.ofMillis(30_500), fence.window(new Kind("slow")));
        assertEquals(new AttemptBounds(100, 30_000), fence.bounds(new Kind("slow")));
        assertEquals(Duration.ofMillis(30_500), fence.longestWindow());
        assertEquals(Duration.ofMillis(900), FENCE.longestWindow());
    }

    /**
     * Parked and waiting on the last pool (assign-timeout each), the offers given back on the way (the longer hold of
     * keyed attempts: twice affinity-wait plus place-wait).
     */
    @Test
    void longestWaitOfAnAttempt() {
        assertEquals(Duration.ofMillis(600), SETTINGS.offerHold(true));
        assertEquals(Duration.ofMillis(320), SETTINGS.offerHold(false));
        assertEquals(Duration.ofMillis(2 * 2_000 + 2 * 600), SETTINGS.longestWait());
    }

    @Test
    void attemptTimeoutMustBeAboveTheLongestWaitAndWindow() {
        final Duration bound = Duration.ofMillis(5_200 + 900);
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SETTINGS.checkAttemptTimeout(bound));
        assertTrue(e.getMessage().contains("attempt timeout"), e.getMessage());
        assertDoesNotThrow(() -> SETTINGS.checkAttemptTimeout(bound.plusMillis(1)));
        assertThrows(IllegalArgumentException.class, () -> SETTINGS.withFence(FENCE.withRunWithin(new Kind("slow"), Duration.ofMinutes(1)))
            .checkAttemptTimeout(Duration.ofMinutes(1)));
    }

    @Test
    void defaultsFitTheDefaultAttemptTimeoutOfTheQueue() {
        assertDoesNotThrow(() -> RemoteSettings.DEFAULTS.checkAttemptTimeout(Duration.ofMinutes(15)));
    }

    @Test
    void withFenceReplacesOnlyTheFence() {
        final RemoteSettings replaced = SETTINGS.withFence(Fence.DEFAULTS);
        assertEquals(Fence.DEFAULTS, replaced.fence());
        assertEquals(SETTINGS, replaced.withFence(FENCE));
    }
}
