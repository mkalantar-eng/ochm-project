package switchx.research.bench;

import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentMap;

/**
 * Shared helpers for the benchmarks.
 *
 * <p>Every benchmark takes an {@code impl} parameter:
 * <ul>
 *   <li>{@code jdk}     - {@link java.util.concurrent.ConcurrentHashMap} from the running JDK (unmodified)</li>
 *   <li>{@code switchx} - {@link switchx.research.ObservableConcurrentHashMap} (the modified copy)</li>
 *   <li>{@code caffeine} - Caffeine 3.3.1 unbounded cache, {@code asMap()} view (no expiry, no listener)</li>
 *   <li>{@code coherence} - Coherence CE 26.1 {@code LocalCache}, unlimited units, no expiry
 *       ({@link CoherenceMap})</li>
 * </ul>
 * {@code IterationBenchmark} uses ConcurrentHashMap-only bulk operations and runs jdk and switchx only.
 * JMH runs every parameter combination in its own forked JVM, so each JVM only ever
 * loads/uses one implementation and all call sites stay monomorphic.
 */
final class Maps {
    static final String JDK = "jdk";
    static final String SWITCHX = "switchx";
    static final String CAFFEINE = "caffeine";
    static final String COHERENCE = "coherence";

    /** Set by CompareRunner --pollute: -Dbench.pollute=true. */
    static final boolean POLLUTE = Boolean.getBoolean("bench.pollute");

    static {
        if (POLLUTE) {
            pollute();
        }
    }

    private Maps() {}

    /** Key type used only for profile pollution. */
    private record PollKey(int id) {}

    /**
     * Makes the JIT type profiles of every map class look like real-world use with many key
     * types, before any benchmark code runs.
     *
     * <p>The JDK's ConcurrentHashMap is shared with the JDK itself and with JMH, so call sites
     * such as {@code key.hashCode()} / {@code key.equals()} inside it have already seen many
     * key classes (megamorphic: not inlined). The switchx copy is private to the benchmark and
     * would otherwise only ever see Integer (monomorphic: inlined), an unfair advantage.
     * This runs the same mixed-key workload on both classes so they start from equivalent
     * profiles. It runs in every fork regardless of {@code impl}, so both forks do identical work.
     */
    static void pollute() {
        final int rounds = 200_000;
        final int keySpace = 1024;
        Object[][] keys = new Object[5][keySpace];
        for (int i = 0; i < keySpace; i++) {
            keys[0][i] = "k" + i;
            keys[1][i] = (long) i;
            keys[2][i] = (double) i;
            keys[3][i] = new PollKey(i);
            keys[4][i] = i + 100_000;           // Integer too, as in real use
        }
        // java.util.Map: LocalCache is not a ConcurrentMap (its methods are atomic anyway)
        @SuppressWarnings("unchecked")
        java.util.Map<Object, Object>[] maps = new java.util.Map[] {
                new java.util.concurrent.ConcurrentHashMap<>(),
                new switchx.research.ObservableConcurrentHashMap<>(),
                com.github.benmanes.caffeine.cache.Caffeine.newBuilder().build().asMap(),
                new com.tangosol.net.cache.LocalCache()
        };
        long sink = 0;
        for (java.util.Map<Object, Object> m : maps) {
            for (int r = 0; r < rounds; r++) {
                Object k = keys[r % 5][(r / 5) & (keySpace - 1)];
                m.put(k, k);
                m.putIfAbsent(k, k);
                if (m.get(k) != null) sink++;
                if (m.containsKey(k)) sink++;
                m.computeIfAbsent(k, x -> x);
                m.merge(k, k, (a, b) -> a);
                m.compute(k, (kk, v) -> v);
                m.replace(k, k);
                if ((r & 3) == 0) m.remove(k);
            }
            for (Object v : m.values()) sink += v.hashCode();
            sink += m.size();
        }
        if (sink == 42) System.out.print("");  // keep the work observable
    }

    static ConcurrentMap<Integer, Integer> create(String impl) {
        return switch (impl) {
            case JDK -> new java.util.concurrent.ConcurrentHashMap<>();
            case SWITCHX -> new switchx.research.ObservableConcurrentHashMap<>();
            case CAFFEINE -> com.github.benmanes.caffeine.cache.Caffeine.newBuilder()
                                 .<Integer, Integer>build().asMap();
            case COHERENCE -> new CoherenceMap();
            default -> throw new IllegalArgumentException("unknown impl: " + impl);
        };
    }

    /** As create(impl), presized; LocalCache has no capacity argument, so coherence is not presized. */
    static ConcurrentMap<Integer, Integer> create(String impl, int initialCapacity) {
        return switch (impl) {
            case JDK -> new java.util.concurrent.ConcurrentHashMap<>(initialCapacity);
            case SWITCHX -> new switchx.research.ObservableConcurrentHashMap<>(initialCapacity);
            case CAFFEINE -> com.github.benmanes.caffeine.cache.Caffeine.newBuilder()
                                 .initialCapacity(initialCapacity).<Integer, Integer>build().asMap();
            case COHERENCE -> new CoherenceMap();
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
        String name = map.getClass().getName();
        boolean ok = switch (impl) {
            case JDK -> name.equals("java.util.concurrent.ConcurrentHashMap");
            case SWITCHX -> name.equals("switchx.research.ObservableConcurrentHashMap");
            case CAFFEINE -> name.startsWith("com.github.benmanes.caffeine.cache.");
            case COHERENCE -> map instanceof CoherenceMap;
            default -> false;
        };
        if (!ok) {
            throw new IllegalStateException("impl " + impl + " but got " + map.getClass());
        }
    }
}
