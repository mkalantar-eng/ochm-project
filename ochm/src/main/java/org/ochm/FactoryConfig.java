package org.ochm;

import java.time.Duration;
import java.util.Objects;

/** Configuration of a {@link CacheFactory}. */
public final class FactoryConfig {

    /** How the factory keeps time for its caches (design §11.3). */
    public enum TimekeeperMode {
        /**
         * One daemon thread per factory (the default): a cached tick for
         * reads and cleanup at every tick boundary; caller threads drain
         * only as a fallback.
         */
        THREAD,
        /**
         * No thread; {@link CacheFactory#runTimekeeper()} does one pass.
         * For deterministic tests with a manual {@link Ticker}.
         */
        MANUAL,
        /** No timekeeper: caches behave like standalone maps (caller-thread maintenance). */
        OFF
    }

    private final String name;
    private final Ticker ticker;
    private final TimekeeperMode timekeeper;
    private final Duration clockInterval;
    private final boolean callerFallback;
    private final CacheConfig<?,?> defaultCacheConfig;
    private final int eventThreads;
    private final int eventQueueCapacity;

    private FactoryConfig(Builder b) {
        this.name = b.name;
        this.ticker = b.ticker;
        this.timekeeper = b.timekeeper;
        this.clockInterval = b.clockInterval;
        this.callerFallback = b.callerFallback;
        this.defaultCacheConfig = b.defaultCacheConfig;
        this.eventThreads = b.eventThreads;
        this.eventQueueCapacity = b.eventQueueCapacity;
    }

    /** A builder with the defaults. */
    public static Builder builder() { return new Builder(); }

    /** The default configuration: a timekeeper thread, caller fallback, default caches. */
    public static FactoryConfig defaults() { return new Builder().build(); }

    /** The factory's name, used in thread names (default {@code "cache-factory"}). */
    public String name() { return name; }
    /** The time source of every cache of the factory (default {@link Ticker#system()}). */
    public Ticker ticker() { return ticker; }
    /** How the factory keeps time for its caches (default {@link TimekeeperMode#THREAD}). */
    public TimekeeperMode timekeeper() { return timekeeper; }
    /** How often the timekeeper publishes the cached tick (default ~34 ms = tick/8, D9). */
    public Duration clockInterval() { return clockInterval; }
    /** Whether callers drain when the timekeeper is more than a tick behind (default true, D9). */
    public boolean callerFallback() { return callerFallback; }
    /** Configuration of caches that match no scheme. */
    public CacheConfig<?,?> defaultCacheConfig() { return defaultCacheConfig; }
    /**
     * Mode-D dispatcher threads, shared by all caches of the factory and
     * started on the first {@link Delivery#ASYNC} registration (design §10.6).
     * Default {@code min(4, max(1, NCPU/2))}.
     */
    public int eventThreads() { return eventThreads; }
    /**
     * Capacity of each dispatcher thread's queue, in writes (a write that
     * reports an expired entry and its own change uses one slot); rounded
     * up to a power of two. When a queue is full, events are rejected and
     * reported through {@link MapListener#rejectItem} (decision D8).
     * Default 8192.
     */
    public int eventQueueCapacity() { return eventQueueCapacity; }

    /** Builds a {@link FactoryConfig}; every setting has a default. Not thread-safe. */
    public static final class Builder {
        private String name = "cache-factory";
        private Ticker ticker = Ticker.system();
        private TimekeeperMode timekeeper = TimekeeperMode.THREAD;
        private Duration clockInterval = Duration.ofNanos(1L << (ObservableConcurrentHashMap.TICK_SHIFT - 3));
        private boolean callerFallback = true;
        private CacheConfig<?,?> defaultCacheConfig = CacheConfig.defaults();
        private int eventThreads = Math.min(4, Math.max(1, Runtime.getRuntime().availableProcessors() / 2));
        private int eventQueueCapacity = 8192;

        private Builder() {}

        /** See {@link FactoryConfig#name()}. */
        public Builder name(String name) { this.name = Objects.requireNonNull(name); return this; }
        /** See {@link FactoryConfig#ticker()}; tests pass a manual one. */
        public Builder ticker(Ticker t) { this.ticker = Objects.requireNonNull(t); return this; }
        /** See {@link FactoryConfig#timekeeper()}. */
        public Builder timekeeper(TimekeeperMode m) { this.timekeeper = Objects.requireNonNull(m); return this; }

        /**
         * See {@link FactoryConfig#clockInterval()}.
         *
         * @throws IllegalArgumentException unless {@code 0 < d <= } one tick (2<sup>28</sup> ns)
         */
        public Builder clockInterval(Duration d) {
            if (d.isZero() || d.isNegative() || d.toNanos() > (1L << ObservableConcurrentHashMap.TICK_SHIFT))
                throw new IllegalArgumentException("clockInterval must be in (0, one tick]: " + d);
            this.clockInterval = d;
            return this;
        }

        /** See {@link FactoryConfig#callerFallback()}. */
        public Builder callerFallback(boolean on) { this.callerFallback = on; return this; }

        /** See {@link FactoryConfig#defaultCacheConfig()}. */
        public Builder defaultCacheConfig(CacheConfig<?,?> c) {
            this.defaultCacheConfig = Objects.requireNonNull(c);
            return this;
        }

        /** See {@link FactoryConfig#eventThreads()}; from 1 to 256. */
        public Builder eventThreads(int n) {
            if (n < 1 || n > 256)
                throw new IllegalArgumentException("eventThreads must be in [1, 256]: " + n);
            this.eventThreads = n;
            return this;
        }

        /** See {@link FactoryConfig#eventQueueCapacity()}; from 1 to 2<sup>30</sup>. */
        public Builder eventQueueCapacity(int n) {
            if (n < 1 || n > (1 << 30))
                throw new IllegalArgumentException("eventQueueCapacity must be in [1, 2^30]: " + n);
            this.eventQueueCapacity = n;
            return this;
        }

        /** A configuration with the settings made so far. */
        public FactoryConfig build() { return new FactoryConfig(this); }
    }
}
