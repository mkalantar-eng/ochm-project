package switchx.research.bench;

import java.time.Duration;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy;
import com.tangosol.net.cache.LocalCache;

import switchx.research.Cache;
import switchx.research.CacheConfig;
import switchx.research.CacheFactory;
import switchx.research.Delivery;
import switchx.research.FactoryConfig;
import switchx.research.MapEvent;
import switchx.research.MapListener;
import switchx.research.ObservableConcurrentHashMap;

/**
 * One small interface over the caches compared by the Cache* benchmarks:
 * <ul>
 *   <li>{@code jdk}: java.util.concurrent.ConcurrentHashMap (no TTL, no events; baseline)</li>
 *   <li>{@code ocm}: a standalone {@link ObservableConcurrentHashMap} (caller-thread maintenance)</li>
 *   <li>{@code ocmCache}: a {@link CacheFactory} cache (timekeeper thread, cached tick for reads; mode D)</li>
 *   <li>{@code caffeine}: Caffeine 3.3.1 (default executor = ForkJoinPool.commonPool)</li>
 *   <li>{@code coherence}: Coherence CE 26.1 {@code LocalCache} (unlimited units)</li>
 * </ul>
 * A variant is {@code "impl:mode"}; the mode is a TTL mode ({@code none}, {@code default},
 * {@code perEntry}) or a listener mode ({@code none}, {@code sync}, {@code underLock},
 * {@code async}).
 *
 * <p>Keys and values are preboxed Integers supplied by the caller. Per-entry TTLs come
 * from a fixed table, precomputed in each library's own unit, so no benchmark allocates
 * a Duration per operation.
 */
final class CacheAdapters {

    private CacheAdapters() {}

    interface TtlCache {
        Integer get(Integer k);
        /** Put with the cache's default TTL (or none). */
        void put(Integer k, Integer v);
        /** Put with per-entry TTL number ttlIndex (masked into the TTL table). */
        void putTtl(Integer k, Integer v, int ttlIndex);
        void remove(Integer k);
        long size();
        /**
         * Live entries without running maintenance (so sampling does not
         * cause expiry), given the number of distinct keys inserted so far
         * in a workload that only inserts.
         */
        default long liveNoMaintenance(long inserted) { return size(); }
        /** Waits for asynchronously delivered events (best effort), then releases threads. */
        void close();
        /** Events delivered so far, and rejected (mode D queue full), for the listener benchmarks. */
        default String eventReport() { return ""; }
    }

    static final int TTL_TABLE = 64;   // power of two

    /** TTL configuration: the default TTL and the per-entry TTL table in [base, 2 base). */
    record Ttl(String mode, Duration defaultTtl, Duration[] perEntry) {
        static Ttl of(String mode, Duration base) {
            Duration[] t = new Duration[TTL_TABLE];
            for (int i = 0; i < TTL_TABLE; i++)
                t[i] = base.plus(base.multipliedBy(i).dividedBy(TTL_TABLE));
            return new Ttl(mode, base, t);
        }
        boolean hasDefault() { return mode.equals("default"); }
        boolean perEntryMode() { return mode.equals("perEntry"); }
    }

    static String impl(String variant) { return variant.substring(0, variant.indexOf(':')); }
    static String mode(String variant) { return variant.substring(variant.indexOf(':') + 1); }

    /** A cache for the TTL benchmarks (no listener). */
    static TtlCache forTtl(String variant, int capacity, Duration base) {
        return create(impl(variant), Ttl.of(mode(variant), base), "none", capacity, null);
    }

    /** A cache with no TTL and one counting listener in the given mode. */
    static TtlCache forListener(String variant, int capacity, LongAdder events) {
        return create(impl(variant), Ttl.of("none", Duration.ofHours(1)), mode(variant), capacity, events);
    }

    static TtlCache create(String impl, Ttl ttl, String listener, int capacity, LongAdder events) {
        return switch (impl) {
            case "jdk" -> jdk(ttl, listener, capacity);
            case "ocm" -> ocm(ttl, listener, capacity, events);
            case "ocmCache" -> ocmCache(ttl, listener, capacity, events);
            case "caffeine" -> caffeine(ttl, listener, capacity, events);
            case "coherence" -> coherence(ttl, listener, capacity, events);
            default -> throw new IllegalArgumentException("unknown impl " + impl);
        };
    }

    private static IllegalArgumentException unsupported(String impl, String what) {
        return new IllegalArgumentException(impl + " does not support " + what);
    }

    // ---------------- jdk

    private static TtlCache jdk(Ttl ttl, String listener, int capacity) {
        if (!ttl.mode().equals("none")) throw unsupported("jdk", "TTL");
        if (!listener.equals("none")) throw unsupported("jdk", "listeners");
        java.util.concurrent.ConcurrentHashMap<Integer,Integer> m =
            new java.util.concurrent.ConcurrentHashMap<>(capacity);
        return new TtlCache() {
            public Integer get(Integer k) { return m.get(k); }
            public void put(Integer k, Integer v) { m.put(k, v); }
            public void putTtl(Integer k, Integer v, int i) { throw unsupported("jdk", "TTL"); }
            public void remove(Integer k) { m.remove(k); }
            public long size() { return m.mappingCount(); }
            public void close() {}
        };
    }

    // ---------------- ours

    static final class CountingListener implements MapListener<Integer,Integer> {
        final LongAdder events;
        CountingListener(LongAdder events) { this.events = events; }
        @Override public void entryInserted(MapEvent<Integer,Integer> e) { events.increment(); }
        @Override public void entryUpdated(MapEvent<Integer,Integer> e)  { events.increment(); }
        @Override public void entryDeleted(MapEvent<Integer,Integer> e)  { events.increment(); }
    }

    /** Our map behind either ocm or ocmCache. */
    private static TtlCache ours(ObservableConcurrentHashMap<Integer,Integer> m, Ttl ttl,
                                 Runnable onClose, LongAdder events) {
        final Duration[] table = ttl.perEntry();
        return new TtlCache() {
            public Integer get(Integer k) { return m.get(k); }
            public void put(Integer k, Integer v) { m.put(k, v); }
            public void putTtl(Integer k, Integer v, int i) { m.put(k, v, table[i & (TTL_TABLE - 1)]); }
            public void remove(Integer k) { m.remove(k); }
            public long size() { return m.mappingCount(); }
            public long liveNoMaintenance(long inserted) { return inserted - m.expiryStats().expiredCount(); }
            public void close() { onClose.run(); }
            public String eventReport() {
                String r = events == null ? "" : "events=" + events.sum();
                if (m instanceof Cache<?,?> c) r += " rejected=" + c.stats().rejectedEvents();
                return r;
            }
        };
    }

    private static TtlCache ocm(Ttl ttl, String listener, int capacity, LongAdder events) {
        ObservableConcurrentHashMap<Integer,Integer> m = ttl.hasDefault()
            ? new ObservableConcurrentHashMap<>(capacity, ttl.defaultTtl())
            : new ObservableConcurrentHashMap<>(capacity);
        switch (listener) {
            case "none" -> {}
            case "sync" -> m.addMapListener(new CountingListener(events), false, Delivery.SYNC_AFTER_LOCK);
            case "underLock" -> m.addMapListener(new CountingListener(events), false, Delivery.SYNC_UNDER_LOCK);
            default -> throw unsupported("ocm (standalone)", "listener mode " + listener + "; use ocmCache");
        }
        return ours(m, ttl, () -> {}, events);
    }

    private static TtlCache ocmCache(Ttl ttl, String listener, int capacity, LongAdder events) {
        // -Dbench.eventThreads=N overrides the factory default (profiling mode D)
        FactoryConfig.Builder fb = FactoryConfig.builder().name("bench").eventQueueCapacity(1 << 16);
        Integer et = Integer.getInteger("bench.eventThreads");
        if (et != null) fb.eventThreads(et);
        CacheFactory f = CacheFactory.create(fb.build());
        CacheConfig<Integer,Integer> cfg = CacheConfig.<Integer,Integer>builder()
            .initialCapacity(capacity)
            .defaultTtl(ttl.hasDefault() ? ttl.defaultTtl() : ObservableConcurrentHashMap.EXPIRY_NEVER)
            .build();
        Cache<Integer,Integer> c = f.getCache("bench", cfg);
        switch (listener) {
            case "none" -> {}
            case "sync" -> c.addMapListener(new CountingListener(events), false, Delivery.SYNC_AFTER_LOCK);
            case "underLock" -> c.addMapListener(new CountingListener(events), false, Delivery.SYNC_UNDER_LOCK);
            case "async" -> c.addMapListener(new CountingListener(events), false, Delivery.ASYNC);
            default -> throw unsupported("ocmCache", "listener mode " + listener);
        }
        return ours((ObservableConcurrentHashMap<Integer,Integer>) c, ttl, () -> {
            f.flushEvents(Duration.ofSeconds(30));
            f.close();
        }, events);
    }

    // ---------------- Caffeine

    private static TtlCache caffeine(Ttl ttl, String listener, int capacity, LongAdder events) {
        Caffeine<Object,Object> b = Caffeine.newBuilder().initialCapacity(capacity);
        switch (listener) {
            case "none" -> {}
            // Caffeine reports removals only (explicit, replaced, expired, ...): no insert events.
            case "sync" -> b.executor(Runnable::run).removalListener((k, v, cause) -> events.increment());
            case "async" -> b.removalListener((k, v, cause) -> events.increment());   // commonPool
            default -> throw unsupported("caffeine", "listener mode " + listener);
        }
        final long defNanos = ttl.defaultTtl().toNanos();
        com.github.benmanes.caffeine.cache.Cache<Integer,Integer> c;
        Policy.VarExpiration<Integer,Integer> var = null;
        switch (ttl.mode()) {
            case "none" -> c = b.<Integer,Integer>build();
            case "default" -> c = b.expireAfterWrite(ttl.defaultTtl()).<Integer,Integer>build();
            case "perEntry" -> {
                c = b.expireAfter(new Expiry<Integer,Integer>() {
                    public long expireAfterCreate(Integer k, Integer v, long now) { return defNanos; }
                    public long expireAfterUpdate(Integer k, Integer v, long now, long cur) { return defNanos; }
                    public long expireAfterRead(Integer k, Integer v, long now, long cur) { return cur; }
                }).<Integer,Integer>build();
                var = c.policy().expireVariably().orElseThrow();
            }
            default -> throw unsupported("caffeine", "TTL mode " + ttl.mode());
        }
        final long[] table = new long[TTL_TABLE];
        for (int i = 0; i < TTL_TABLE; i++) table[i] = ttl.perEntry()[i].toNanos();
        final com.github.benmanes.caffeine.cache.Cache<Integer,Integer> cache = c;
        final Policy.VarExpiration<Integer,Integer> vx = var;
        return new TtlCache() {
            public Integer get(Integer k) { return cache.getIfPresent(k); }
            public void put(Integer k, Integer v) { cache.put(k, v); }
            public void putTtl(Integer k, Integer v, int i) {
                vx.put(k, v, table[i & (TTL_TABLE - 1)], TimeUnit.NANOSECONDS);
            }
            public void remove(Integer k) { cache.invalidate(k); }
            public long size() { return cache.estimatedSize(); }
            public void close() {
                cache.cleanUp();
                ForkJoinPool.commonPool().awaitQuiescence(30, TimeUnit.SECONDS);
            }
            public String eventReport() { return events == null ? "" : "events=" + events.sum(); }
        };
    }

    // ---------------- Coherence CE

    private static TtlCache coherence(Ttl ttl, String listener, int capacity, LongAdder events) {
        LocalCache c = new LocalCache(LocalCache.DEFAULT_UNITS,      // unlimited: no size eviction
            ttl.hasDefault() ? (int) ttl.defaultTtl().toMillis() : 0);
        switch (listener) {
            case "none" -> {}
            // LocalCache dispatches synchronously while holding the cache monitor
            case "underLock" -> c.addMapListener(new com.tangosol.util.MapListener() {
                public void entryInserted(com.tangosol.util.MapEvent e) { events.increment(); }
                public void entryUpdated(com.tangosol.util.MapEvent e)  { events.increment(); }
                public void entryDeleted(com.tangosol.util.MapEvent e)  { events.increment(); }
            });
            default -> throw unsupported("coherence LocalCache", "listener mode " + listener);
        }
        final long[] table = new long[TTL_TABLE];
        for (int i = 0; i < TTL_TABLE; i++) table[i] = ttl.perEntry()[i].toMillis();
        return new TtlCache() {
            public Integer get(Integer k) { return (Integer) c.get(k); }
            public void put(Integer k, Integer v) { c.put(k, v); }
            public void putTtl(Integer k, Integer v, int i) { c.put(k, v, table[i & (TTL_TABLE - 1)]); }
            public void remove(Integer k) { c.remove(k); }
            public long size() { return c.size(); }
            public long liveNoMaintenance(long inserted) { return c.getUnits(); }   // size() would evict
            public void close() {}
            public String eventReport() { return events == null ? "" : "events=" + events.sum(); }
        };
    }
}
