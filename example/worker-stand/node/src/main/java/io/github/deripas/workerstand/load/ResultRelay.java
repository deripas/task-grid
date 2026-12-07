package io.github.deripas.workerstand.load;

/**
 * Port: the end of an attempt to the generator of the node that made it. Implemented by an adapter of the cluster.
 */
public interface ResultRelay {
    /**
     * Fire and forget: the generator of {@code origin} is gone - dropped (its partitions are gone with it).
     */
    void send(String origin, LoadGenerator.Outcome outcome);
}
