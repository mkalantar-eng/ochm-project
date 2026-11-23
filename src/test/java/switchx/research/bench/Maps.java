package switchx.research.bench;

import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentMap;

/**
 * Shared helpers for the benchmarks.
 *
 * <p>Every benchmark takes an {@code impl} parameter:
 * <ul>
 *   <li>{@code jdk}     - {@link java.util.concurrent.ConcurrentHashMap} from the running JDK (unmodified)</li>
 *   <li>{@code switchx} - {@link switchx.research.ConcurrentHashMap} (the modified copy)</li>
 * </ul>
 * JMH runs every parameter combination in its own forked JVM, so each JVM only ever
 * loads/uses one implementation and all call sites stay monomorphic.
 */
final class Maps {
    static final String JDK = "jdk";
    static final String SWITCHX = "switchx";

    private Maps() {}

    static ConcurrentMap<Integer, Integer> create(String impl) {
        return switch (impl) {
            case JDK -> new java.util.concurrent.ConcurrentHashMap<>();
            case SWITCHX -> new switchx.research.ConcurrentHashMap<>();
            default -> throw new IllegalArgumentException("unknown impl: " + impl);
        };
    }

    static ConcurrentMap<Integer, Integer> create(String impl, int initialCapacity) {
        return switch (impl) {
            case JDK -> new java.util.concurrent.ConcurrentHashMap<>(initialCapacity);
            case SWITCHX -> new switchx.research.ConcurrentHashMap<>(initialCapacity);
            default -> throw new IllegalArgumentException("unknown impl: " + impl);
        };
    }

    /** Boxed keys 0..n-1 (pre-boxed so boxing cost is not measured). */
    static Integer[] keys(int n, int offset) {
        Integer[] keys = new Integer[n];
        for (int i = 0; i < n; i++) {
            keys[i] = offset + i;
        }
        return keys;
    }

    /** Fills a map with keys[i] -> keys[i]. */
    static void fill(ConcurrentMap<Integer, Integer> map, Integer[] keys) {
        for (Integer k : keys) {
            map.put(k, k);
        }
    }

    /**
     * A random access pattern over [0, n), length a power of two so a cursor can be
     * advanced with a mask. Random order defeats hardware prefetching on large maps.
     */
    static int[] randomIndices(int n, int length, long seed) {
        if (Integer.bitCount(length) != 1) {
            throw new IllegalArgumentException("length must be a power of two");
        }
        SplittableRandom rnd = new SplittableRandom(seed);
        int[] idx = new int[length];
        for (int i = 0; i < length; i++) {
            idx[i] = rnd.nextInt(n);
        }
        return idx;
    }

    static void checkImpl(Object map, String impl) {
        String expected = JDK.equals(impl)
                ? "java.util.concurrent.ConcurrentHashMap"
                : "switchx.research.ConcurrentHashMap";
        if (!map.getClass().getName().equals(expected)) {
            throw new IllegalStateException("expected " + expected + " but got " + map.getClass());
        }
    }
}
