package switchx.research;

import java.time.Duration;
import java.util.Objects;

/** Configuration of a {@link CacheFactory}. */
public final class FactoryConfig {

    /** How the factory keeps time for its caches (design §12.1). */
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

    private FactoryConfig(Builder b) {
        this.name = b.name;
        this.ticker = b.ticker;
        this.timekeeper = b.timekeeper;
        this.clockInterval = b.clockInterval;
        this.callerFallback = b.callerFallback;
        this.defaultCacheConfig = b.defaultCacheConfig;
    }

    public static Builder builder() { return new Builder(); }

    public static FactoryConfig defaults() { return new Builder().build(); }

    /** Used in thread names. */
    public String name() { return name; }
    public Ticker ticker() { return ticker; }
    public TimekeeperMode timekeeper() { return timekeeper; }
    /** How often the timekeeper publishes the cached tick (default ~34 ms = tick/8, D9). */
    public Duration clockInterval() { return clockInterval; }
    /** Whether callers drain when the timekeeper is more than a tick behind (default true, D9). */
    public boolean callerFallback() { return callerFallback; }
    /** Configuration of caches that match no scheme. */
    public CacheConfig<?,?> defaultCacheConfig() { return defaultCacheConfig; }

    public static final class Builder {
        private String name = "cache-factory";
        private Ticker ticker = Ticker.system();
        private TimekeeperMode timekeeper = TimekeeperMode.THREAD;
        private Duration clockInterval = Duration.ofNanos(1L << (ConcurrentHashMap.TICK_SHIFT - 3));
        private boolean callerFallback = true;
        private CacheConfig<?,?> defaultCacheConfig = CacheConfig.defaults();

        private Builder() {}

        public Builder name(String name) { this.name = Objects.requireNonNull(name); return this; }
        public Builder ticker(Ticker t) { this.ticker = Objects.requireNonNull(t); return this; }
        public Builder timekeeper(TimekeeperMode m) { this.timekeeper = Objects.requireNonNull(m); return this; }

        public Builder clockInterval(Duration d) {
            if (d.isZero() || d.isNegative() || d.toNanos() > (1L << ConcurrentHashMap.TICK_SHIFT))
                throw new IllegalArgumentException("clockInterval must be in (0, one tick]: " + d);
            this.clockInterval = d;
            return this;
        }

        public Builder callerFallback(boolean on) { this.callerFallback = on; return this; }

        public Builder defaultCacheConfig(CacheConfig<?,?> c) {
            this.defaultCacheConfig = Objects.requireNonNull(c);
            return this;
        }

        public FactoryConfig build() { return new FactoryConfig(this); }
    }
}
