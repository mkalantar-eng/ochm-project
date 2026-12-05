package org.ochm.bench;

import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentMap;

/**
 * Shared helpers for the benchmarks.
 *
 * <p>Every benchmark takes an {@code impl} parameter:
 * <ul>
 *   <li>{@code jdk}     - {@link java.util.concurrent.ConcurrentHashMap} from the running JDK (unmodified)</li>
 *   <li>{@code ochm} - {@link org.ochm.ObservableConcurrentHashMap} (the modified copy)</li>
  *   <li>{@code ochmTtl} - the same with a default TTL of one hour, so every entry carries a deadline</li>
  *   <li>{@code ochmCache} - a {@link org.ochm.CacheFactory} cache with that TTL (cached tick for reads)</li>
 *   <li>{@code caffeine} - Caffeine 3.3.1 unbounded cache, {@code asMap()} view (no expiry, no listener)</li>
 *   <li>{@code coherence} - Coherence CE 26.1 {@code LocalCache}, unlimited units, no expiry
 *       ({@link CoherenceMap})</li>
 * </ul>
 * {@code IterationBenchmark} uses ConcurrentHashMap-only bulk operations and runs jdk and ochm only.
 * JMH runs every parameter combination in its own forked JVM, so each JVM only ever
 * loads/uses one implementation and all call sites stay monomorphic.
 */
final class Maps {
    static final String JDK = "jdk";
    static final String OCHM = "ochm";
    /** ochm with a default TTL of one hour: every entry has a deadline (none expires during a run). */
    static final String OCHM_TTL = "ochmTtl";
    /** A CacheFactory cache with the same TTL: reads use the timekeeper's cached tick, not the clock. */
    static final String OCHM_CACHE = "ochmCache";
    static final java.time.Duration BENCH_TTL = java.time.Duration.ofHours(1);

    private static org.ochm.CacheFactory factory;
    /** The cache handed out last; destroyed when the next one is made (benchmarks use one at a time). */
    private static String lastCacheName;
    private static long cacheSeq;

    /**
     * A fresh factory cache. The previous one is destroyed first: PopulateBenchmark makes a map
     * per invocation, and caches left in the factory would pile up on the heap and stay on the
     * timekeeper's work list for the rest of the fork.
     */
    private static synchronized ConcurrentMap<Integer, Integer> factoryCache(int initialCapacity) {
        if (factory == null)
            factory = org.ochm.CacheFactory.create(org.ochm.FactoryConfig.builder().name("bench").build());
        if (lastCacheName != null)
            factory.destroyCacheNow(lastCacheName);
        var name = "bench-" + (++cacheSeq);
        lastCacheName = name;
        return factory.getCache(name, org.ochm.CacheConfig.<Integer, Integer>builder()
            .defaultTtl(BENCH_TTL).initialCapacity(initialCapacity).build());
    }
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
     * key classes (megamorphic: not inlined). The ochm copy is private to the benchmark and
     * would otherwise only ever see Integer (monomorphic: inlined), an unfair advantage.
     * This runs the same mixed-key workload on both classes so they start from equivalent
     * profiles. It runs in every fork regardless of {@code impl}, so both forks do identical work.
     */
    static void pollute() {
        final var rounds = 200_000;
        final var keySpace = 1024;
        var keys = new Object[5][keySpace];
        for (var i = 0; i < keySpace; i++) {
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
                new org.ochm.ObservableConcurrentHashMap<>(),
                com.github.benmanes.caffeine.cache.Caffeine.newBuilder().build().asMap(),
                new com.tangosol.net.cache.LocalCache()
        };
        long sink = 0;
        for (java.util.Map<Object, Object> m : maps) {
            for (var r = 0; r < rounds; r++) {
                var k = keys[r % 5][(r / 5) & (keySpace - 1)];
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
            for (var v : m.values()) sink += v.hashCode();
            sink += m.size();
        }
        if (sink == 42) System.out.print("");  // keep the work observable
    }

    static ConcurrentMap<Integer, Integer> create(String impl) {
        return switch (impl) {
            case JDK -> new java.util.concurrent.ConcurrentHashMap<>();
            case OCHM -> new org.ochm.ObservableConcurrentHashMap<>();
            case OCHM_TTL -> new org.ochm.ObservableConcurrentHashMap<>(16, BENCH_TTL);
            case OCHM_CACHE -> factoryCache(16);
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
            case OCHM -> new org.ochm.ObservableConcurrentHashMap<>(initialCapacity);
            case OCHM_TTL -> new org.ochm.ObservableConcurrentHashMap<>(initialCapacity, BENCH_TTL);
            case OCHM_CACHE -> factoryCache(initialCapacity);
            case CAFFEINE -> com.github.benmanes.caffeine.cache.Caffeine.newBuilder()
                                 .initialCapacity(initialCapacity).<Integer, Integer>build().asMap();
            case COHERENCE -> new CoherenceMap();
            default -> throw new IllegalArgumentException("unknown impl: " + impl);
        };
    }

    /** Boxed keys 0..n-1 (pre-boxed so boxing cost is not measured). */
    static Integer[] keys(int n, int offset) {
        var keys = new Integer[n];
        for (var i = 0; i < n; i++) {
            keys[i] = offset + i;
        }
        return keys;
    }

    /** Fills a map with keys[i] -> keys[i]. */
    static void fill(ConcurrentMap<Integer, Integer> map, Integer[] keys) {
        for (var k : keys) {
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
        var rnd = new SplittableRandom(seed);
        var idx = new int[length];
        for (var i = 0; i < length; i++) {
            idx[i] = rnd.nextInt(n);
        }
        return idx;
    }

    static void checkImpl(Object map, String impl) {
        var name = map.getClass().getName();
        boolean ok = switch (impl) {
            case JDK -> name.equals("java.util.concurrent.ConcurrentHashMap");
            case OCHM, OCHM_TTL -> name.equals("org.ochm.ObservableConcurrentHashMap");
            case OCHM_CACHE -> name.equals("org.ochm.CacheImpl");
            case CAFFEINE -> name.startsWith("com.github.benmanes.caffeine.cache.");
            case COHERENCE -> map instanceof CoherenceMap;
            default -> false;
        };
        if (!ok) {
            throw new IllegalStateException("impl " + impl + " but got " + map.getClass());
        }
    }
}
