package io.github.deripas.taskgrid.worker.remote.domain;

import lombok.experimental.UtilityClass;

import lombok.experimental.UtilityClass;

/**
 * Rendezvous hashing: the preferred runner of a key is the one with the highest score(key, worker).
 * When a runner leaves, only its keys move to the next ones.
 */
@UtilityClass
public class Hrw {
    /**
     * Compare scores with {@link Long#compareUnsigned}.
     */
    public static long score(String key, WorkerId worker) {
        long h = 0xcbf29ce484222325L;
        h = fnv(h, key);
        h = (h ^ 0xff) * 0x100000001b3L;
        h = fnv(h, worker.value());
        // splitmix64 finalizer: FNV mixes the high bits poorly
        h = (h ^ (h >>> 30)) * 0xbf58476d1ce4e5b9L;
        h = (h ^ (h >>> 27)) * 0x94d049bb133111ebL;
        return h ^ (h >>> 31);
    }

    /**
     * The preferred worker of the key; {@code null} - no workers.
     */
    public static WorkerId best(String key, Iterable<WorkerId> workers) {
        WorkerId best = null;
        for (WorkerId w : workers) {
            if (best == null || Long.compareUnsigned(score(key, w), score(key, best)) > 0) {
                best = w;
            }
        }
        return best;
    }

    private static long fnv(long seed, String s) {
        long h = seed;
        for (int i = 0; i < s.length(); i++) {
            h = (h ^ s.charAt(i)) * 0x100000001b3L;
        }
        return h;
    }
}
