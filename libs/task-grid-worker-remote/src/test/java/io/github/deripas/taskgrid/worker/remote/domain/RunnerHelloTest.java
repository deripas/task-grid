package io.github.deripas.taskgrid.worker.remote.domain;

import io.github.deripas.taskgrid.worker.Kind;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The capacity of a runner is bounded: the sums of a pool stay far from overflow.
 */
class RunnerHelloTest {
    @Test
    void capacityIsBounded() {
        assertDoesNotThrow(() -> hello(1));
        assertDoesNotThrow(() -> hello(RunnerHello.MAX_CAPACITY));
        assertThrows(IllegalArgumentException.class, () -> hello(0));
        assertThrows(IllegalArgumentException.class, () -> hello(RunnerHello.MAX_CAPACITY + 1));
    }

    private static RunnerHello hello(int capacity) {
        return new RunnerHello(new WorkerId("w"), "i", new Kind("k"), capacity);
    }
}
