package io.github.deripas.taskgrid.worker.remote.settings;

import lombok.experimental.UtilityClass;

import lombok.experimental.UtilityClass;

import java.time.Duration;
import java.util.Objects;

/**
 * Checks of the durations in the settings. Apart from the settings themselves: {@link RemoteSettings} holds a
 * {@link Fence}, and static helpers of one of them would tie the initialization of the two classes into a cycle.
 */
@UtilityClass
class Durations {
    static void positive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (!value.isPositive()) {
            throw new IllegalArgumentException(name + " must be positive: " + value);
        }
    }

    static void notNegative(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative: " + value);
        }
    }
}
