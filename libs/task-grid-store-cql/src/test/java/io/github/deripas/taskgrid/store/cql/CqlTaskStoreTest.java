package io.github.deripas.taskgrid.store.cql;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The store without a database: what it checks before it starts.
 */
class CqlTaskStoreTest {
    @Test
    void consistencyMustGiveReadYourWrites() {
        assertDoesNotThrow(() -> CqlTaskStore.requireReadYourWrites("LOCAL_QUORUM", "journal"));
        assertDoesNotThrow(() -> CqlTaskStore.requireReadYourWrites("QUORUM", null));
        assertThrows(IllegalArgumentException.class, () -> CqlTaskStore.requireReadYourWrites("LOCAL_ONE", null));
        assertThrows(IllegalArgumentException.class, () -> CqlTaskStore.requireReadYourWrites("ONE", "journal"));
    }
}
