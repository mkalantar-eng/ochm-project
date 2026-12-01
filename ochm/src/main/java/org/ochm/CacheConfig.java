package org.ochm;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuration of one {@link Cache} (design §11). Immutable, with value
 * equality: {@link CacheFactory#getCache(String, CacheConfig)} fails if a
 * cache of that name exists with a different configuration.
 *
 * <pre>{@code
 * CacheConfig<String, Order> cfg = CacheConfig.<String, Order>builder()
 *     .defaultTtl(Duration.ofMinutes(5))
 *     .clearEvents(ClearEvents.PER_ENTRY)
 *     .build();
 * }</pre>
 */
public final class CacheConfig<K,V> {

    private final Duration defaultTtl;
    private final int initialCapacity;
    private final ClearEvents clearEvents;
    private final Delivery defaultDelivery;
    private final int wheelSlots;
    private final int expiryShards;
    private final long maxSize;
    private final int drainNodeBudget;
    private final Duration drainTimeBudget;

    private CacheConfig(Builder<K,V> b) {
        this.defaultTtl = b.defaultTtl;
        this.initialCapacity = b.initialCapacity;
        this.clearEvents = b.clearEvents;
        this.defaultDelivery = b.defaultDelivery;
        this.wheelSlots = b.wheelSlots;
        this.expiryShards = b.expiryShards;
        this.maxSize = b.maxSize;
        this.drainNodeBudget = b.drainNodeBudget;
        this.drainTimeBudget = b.drainTimeBudget;
    }

    /** A builder with the defaults: no expiry, 16 entries, no clear events, mode B. */
    public static <K,V> Builder<K,V> builder() {
        return new Builder<>();
    }

    /** The default configuration. */
    public static <K,V> CacheConfig<K,V> defaults() {
        return new Builder<K,V>().build();
    }

    /** The TTL of entries written without one, or {@link ExpiringMap#EXPIRY_NEVER}. */
    public Duration defaultTtl() { return defaultTtl; }
    /** The expected number of entries, as for {@link ObservableConcurrentHashMap#ObservableConcurrentHashMap(int)}. */
    public int initialCapacity() { return initialCapacity; }
    /** What {@code clear()} reports to listeners (decision D6). */
    public ClearEvents clearEvents() { return clearEvents; }
    /** The delivery of listeners registered without one. */
    public Delivery defaultDelivery() { return defaultDelivery; }
    /** The number of expiry wheel slots (a power of two). */
    public int wheelSlots() { return wheelSlots; }
    /** Expiry index shards, a power of two up to 8; 0 (the default) means one per 4 CPUs. */
    public int expiryShards() { return expiryShards; }
    /** The maximum size, or 0 (the default) for none; see {@link ExpiringMap#maxSize()}. */
    public long maxSize() { return maxSize; }
    /** Index nodes visited per maintenance run (design §9.2). */
    public int drainNodeBudget() { return drainNodeBudget; }
    /** Time per maintenance run; zero means no time limit. */
    public Duration drainTimeBudget() { return drainTimeBudget; }

    /** A builder starting from this configuration. */
    public Builder<K,V> toBuilder() {
        var b = new Builder<K,V>();
        b.defaultTtl = defaultTtl;
        b.initialCapacity = initialCapacity;
        b.clearEvents = clearEvents;
        b.defaultDelivery = defaultDelivery;
        b.wheelSlots = wheelSlots;
        b.expiryShards = expiryShards;
        b.maxSize = maxSize;
        b.drainNodeBudget = drainNodeBudget;
        b.drainTimeBudget = drainTimeBudget;
        return b;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof CacheConfig<?,?> c
            && defaultTtl.equals(c.defaultTtl)
            && initialCapacity == c.initialCapacity
            && clearEvents == c.clearEvents
            && defaultDelivery == c.defaultDelivery
            && wheelSlots == c.wheelSlots
            && expiryShards == c.expiryShards
            && maxSize == c.maxSize
            && drainNodeBudget == c.drainNodeBudget
            && drainTimeBudget.equals(c.drainTimeBudget);
    }

    @Override
    public int hashCode() {
        return Objects.hash(defaultTtl, initialCapacity, clearEvents, defaultDelivery,
                            wheelSlots, expiryShards, maxSize, drainNodeBudget, drainTimeBudget);
    }

    @Override
    public String toString() {
        return "CacheConfig{defaultTtl=" + (defaultTtl.equals(ExpiringMap.EXPIRY_NEVER) ? "never" : defaultTtl)
            + ", initialCapacity=" + initialCapacity + ", clearEvents=" + clearEvents
            + ", defaultDelivery=" + defaultDelivery + ", wheelSlots=" + wheelSlots
            + ", expiryShards=" + (expiryShards == 0 ? "auto" : expiryShards)
            + ", maxSize=" + (maxSize == 0 ? "none" : maxSize)
            + ", drainNodeBudget=" + drainNodeBudget + ", drainTimeBudget=" + drainTimeBudget + "}";
    }

    /** Builds a {@link CacheConfig}; every setting has a default. Not thread-safe. */
    public static final class Builder<K,V> {
        private Duration defaultTtl = ExpiringMap.EXPIRY_NEVER;
        private int initialCapacity = 16;
        private ClearEvents clearEvents = ClearEvents.NONE;
        private Delivery defaultDelivery = Delivery.SYNC_AFTER_LOCK;
        private int wheelSlots = ObservableConcurrentHashMap.WHEEL_SLOTS;
        private int expiryShards = 0;
        private long maxSize = 0L;
        private int drainNodeBudget = ObservableConcurrentHashMap.DRAIN_NODE_BUDGET;
        private Duration drainTimeBudget = Duration.ofNanos(ObservableConcurrentHashMap.DRAIN_TIME_BUDGET);

        private Builder() {}

        /**
         * A positive TTL, or {@link ExpiringMap#EXPIRY_NEVER} (the default).
         *
         * @throws IllegalArgumentException for a zero or negative TTL, or {@link ExpiringMap#KEEP_TTL}
         */
        public Builder<K,V> defaultTtl(Duration ttl) {
            var code = ObservableConcurrentHashMap.ttlCode(ttl);
            if (code == ObservableConcurrentHashMap.TTL_EXPIRED || code == ObservableConcurrentHashMap.TTL_KEEP)
                throw new IllegalArgumentException("default TTL must be positive or EXPIRY_NEVER: " + ttl);
            this.defaultTtl = ttl;
            return this;
        }

        /** The expected number of entries (default 16); not negative. */
        public Builder<K,V> initialCapacity(int n) {
            if (n < 0) throw new IllegalArgumentException("initialCapacity < 0");
            this.initialCapacity = n;
            return this;
        }

        /** What {@code clear()} reports (decision D6); default NONE. */
        public Builder<K,V> clearEvents(ClearEvents mode) {
            this.clearEvents = Objects.requireNonNull(mode);
            return this;
        }

        /** Delivery used by {@code addMapListener(l)} / {@code addKeyListener(l, k)}. */
        public Builder<K,V> defaultDelivery(Delivery d) {
            this.defaultDelivery = Objects.requireNonNull(d);
            return this;
        }

        /** Expiry wheel slots, a power of two >= 64 (default 4096, ~18 min per revolution). */
        public Builder<K,V> wheelSlots(int n) {
            if (n < 64 || Integer.bitCount(n) != 1)
                throw new IllegalArgumentException("wheelSlots must be a power of two >= 64: " + n);
            this.wheelSlots = n;
            return this;
        }

        /**
         * Expiry index shards: 1, 2, 4 or 8, or 0 (the default) for one per 4 CPUs,
         * at most 8 (design §8.2). Each shard is drained by the threads writing
         * into it, so more shards let more threads file and expire TTL entries in
         * parallel. Each also costs 16-34 KB once a thread writes into it (with the
         * default {@link #wheelSlots}), so for many small TTL caches 1 is cheaper.
         */
        public Builder<K,V> expiryShards(int n) {
            if (n < 0 || n > ObservableConcurrentHashMap.MAX_EXPIRY_SHARDS || (n != 0 && Integer.bitCount(n) != 1))
                throw new IllegalArgumentException(
                    "expiryShards must be 0 (auto) or a power of two <= "
                    + ObservableConcurrentHashMap.MAX_EXPIRY_SHARDS + ": " + n);
            this.expiryShards = n;
            return this;
        }

        /**
         * Maximum number of entries, or 0 (the default) for none. A full
         * cache evicts nothing: it drops writes that would add an entry
         * and reports them through {@link MapListener#rejectItem} with
         * cause {@link MapEvent.Cause#MAP_FULL} (see {@link ExpiringMap#maxSize()}).
         */
        public Builder<K,V> maxSize(long n) {
            if (n < 0) throw new IllegalArgumentException("maxSize < 0: " + n);
            this.maxSize = n;
            return this;
        }

        /** Index nodes visited per maintenance run (default 1024, design §9.2). */
        public Builder<K,V> drainNodeBudget(int n) {
            if (n <= 0) throw new IllegalArgumentException("drainNodeBudget <= 0");
            this.drainNodeBudget = n;
            return this;
        }

        /** Time per maintenance run (default 1 ms); zero means no time limit. */
        public Builder<K,V> drainTimeBudget(Duration d) {
            if (d.isNegative()) throw new IllegalArgumentException("negative drainTimeBudget");
            this.drainTimeBudget = d;
            return this;
        }

        /** A configuration with the settings made so far. */
        public CacheConfig<K,V> build() {
            return new CacheConfig<>(this);
        }
    }
}
