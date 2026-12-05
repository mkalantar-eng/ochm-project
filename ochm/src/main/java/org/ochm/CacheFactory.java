package org.ochm;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Pattern;

/**
 * Creates and manages independent, named {@link Cache}s in one
 * application (design §11), modelled on Coherence's {@code CacheFactory}
 * but as an object, so tests and subsystems can each have their own.
 *
 * <p>Threads belong to the factory, never to a cache: one optional
 * timekeeper thread (design §11.3) serves every cache of the factory and
 * starts on the first TTL write in any of them; a fixed set of event
 * dispatcher threads ({@link FactoryConfig#eventThreads()}, design §10.6)
 * delivers {@link Delivery#ASYNC} events of every cache and starts on the
 * first such registration. All stop on {@link #close()}.
 */
public final class CacheFactory implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(CacheFactory.class.getName());
    private static CacheFactory defaultFactory;

    /** The process-wide default factory, created on first use (again after it is closed). */
    public static synchronized CacheFactory getDefault() {
        if (defaultFactory == null || defaultFactory.closed)
            defaultFactory = new CacheFactory(FactoryConfig.builder().name("default").build());
        return defaultFactory;
    }

    /** A new, independent factory with the default configuration. */
    public static CacheFactory create() {
        return new CacheFactory(FactoryConfig.defaults());
    }

    /** A new, independent factory. */
    public static CacheFactory create(FactoryConfig config) {
        return new CacheFactory(Objects.requireNonNull(config));
    }

    private record Scheme(String pattern, Pattern regex, int literalChars, int order,
                          CacheConfig<?,?> config) {}

    private final FactoryConfig config;
    private final Ticker ticker;
    private final long origin;
    private final TickClock clock;          // null when the timekeeper is OFF
    private final int callerDrainLag;
    private final CacheHooks hooks = new CacheHooks() {
        @Override public void wheelCreated(ObservableConcurrentHashMap<?,?> map) { CacheFactory.this.wheelCreated(map); }
        @Override public EventDispatcher eventDispatcher() { return CacheFactory.this.eventDispatcher(); }
    };
    private final AtomicInteger cacheCount = new AtomicInteger();
    private final ConcurrentMap<String, CacheImpl<?,?>> caches = new ConcurrentHashMap<>();
    private final List<Scheme> schemes = new CopyOnWriteArrayList<>();
    /**
     * Caches with an expiry index: the timekeeper's work list. Held by
     * identity: maps are equal when their contents are, so list methods
     * that use equals (contains, remove) could confuse two caches. Added
     * (addTimed) and removed (destroy) under this list's monitor, so a
     * cache destroyed while its first TTL write runs is never left on it.
     */
    private final List<ObservableConcurrentHashMap<?,?>> timed = new CopyOnWriteArrayList<>();
    private final Object lifecycle = new Object();
    private volatile boolean closed;
    private Thread timekeeper;              // guarded by lifecycle
    private EventDispatcher dispatcher;     // guarded by lifecycle; created on first ASYNC registration
    // timekeeper state; touched only by the timekeeper thread or runTimekeeper()
    private int lastCleanupTick;
    private boolean workLeft;

    private CacheFactory(FactoryConfig config) {
        this.config = config;
        this.ticker = config.ticker();
        this.origin = ticker.read();
        var tk = config.timekeeper() != FactoryConfig.TimekeeperMode.OFF;
        this.clock = tk ? new TickClock() : null;
        this.callerDrainLag = !tk ? 0 : config.callerFallback() ? 2 : Integer.MAX_VALUE;
    }

    /** The configuration this factory was created with. */
    public FactoryConfig config() { return config; }

    /**
     * Returns the cache with this name, creating it if needed with the
     * configuration of the most specific matching scheme, or the
     * factory's default configuration.
     *
     * @throws IllegalStateException if the factory is closed
     */
    @SuppressWarnings("unchecked")
    public <K,V> Cache<K,V> getCache(String name) {
        Objects.requireNonNull(name);
        var c = caches.get(name);
        if (c != null)
            return (Cache<K,V>)c;
        return getOrCreate(name, (CacheConfig<K,V>)configFor(name), false);
    }

    /**
     * Returns the cache with this name, creating it with the given
     * configuration if needed (schemes are not consulted).
     *
     * @throws IllegalStateException if the cache exists with a different
     *         configuration, or the factory is closed
     */
    public <K,V> Cache<K,V> getCache(String name, CacheConfig<K,V> config) {
        return getOrCreate(Objects.requireNonNull(name), Objects.requireNonNull(config), true);
    }

    @SuppressWarnings("unchecked")
    private <K,V> Cache<K,V> getOrCreate(String name, CacheConfig<K,V> cfg, boolean strict) {
        if (closed)
            throw new IllegalStateException("CacheFactory '" + config.name() + "' is closed");
        var c = (CacheImpl<K,V>)caches.computeIfAbsent(name, n ->
            new CacheImpl<K,V>(n, this, cfg, ticker, origin, clock, hooks, callerDrainLag,
                               cacheCount.incrementAndGet() * 0x61C88647));
        if (strict && !c.config().equals(cfg))
            throw new IllegalStateException("cache '" + name + "' exists with a different configuration: "
                                            + c.config());
        if (closed) {                       // raced with close()
            destroy(c, false, false);
            throw new IllegalStateException("CacheFactory '" + config.name() + "' is closed");
        }
        return c;
    }

    /**
     * Configures caches created later whose names match the pattern;
     * {@code *} matches any run of characters (e.g. {@code "session-*"}).
     * The pattern with the most literal characters wins; ties go to the
     * earliest definition.
     */
    public void defineScheme(String namePattern, CacheConfig<?,?> config) {
        Objects.requireNonNull(namePattern);
        Objects.requireNonNull(config);
        var parts = namePattern.split("\\*", -1);   // literal runs between wildcards
        var re = new StringBuilder();
        var literal = 0;
        for (var i = 0; i < parts.length; i++) {
            if (i > 0)
                re.append(".*");
            re.append(Pattern.quote(parts[i]));
            literal += parts[i].length();
        }
        schemes.add(new Scheme(namePattern, Pattern.compile(re.toString()), literal, schemes.size(), config));
    }

    /** The configuration a new cache of this name would get from getCache(name). */
    public CacheConfig<?,?> configFor(String name) {
        Scheme best = null;
        for (var s : schemes)
            if (s.regex().matcher(name).matches() &&
                (best == null || s.literalChars() > best.literalChars()))
                best = s;
        return best != null ? best.config() : config.defaultCacheConfig();
    }

    /** Names of the current caches. */
    public Set<String> cacheNames() {
        return Set.copyOf(caches.keySet());
    }

    /**
     * Removes the cache: it is cleared without per-entry events, its
     * listeners get one {@code cacheDestroyed} call and are dropped, and
     * a later getCache(name) creates a new cache. Does nothing if absent.
     */
    public void destroyCache(String name) {
        var c = caches.remove(name);
        if (c != null)
            destroy(c, true, false);
    }

    /**
     * Removes the cache immediately: like {@link #destroyCache}, but
     * events still queued for its {@link Delivery#ASYNC} listeners are
     * discarded instead of delivered, and the call never waits for them.
     * Listeners get {@code cacheDestroyed} at once, on this thread. A
     * listener call already running on another thread is not interrupted
     * and may finish after this returns. Does nothing if absent.
     */
    public void destroyCacheNow(String name) {
        var c = caches.remove(name);
        if (c != null)
            destroy(c, false, true);
    }

    private void destroy(CacheImpl<?,?> c, boolean waitForQueued, boolean discardQueued) {
        caches.remove(c.name(), c);
        c.markDestroyed();                  // first: from now on addTimed refuses c
        synchronized (timed) {              // excludes an addTimed in progress
            timed.removeIf(m -> m == c);
        }
        c.destroy(waitForQueued, discardQueued);
    }

    /**
     * Destroys every cache and stops the factory's threads. Events already
     * queued for {@link Delivery#ASYNC} listeners are delivered first: one
     * wait of up to 5 s for all caches together, then each cache's
     * listeners get {@code cacheDestroyed}. Idempotent.
     */
    @Override
    public void close() {
        Thread t;
        EventDispatcher d;
        synchronized (lifecycle) {
            if (closed)
                return;
            closed = true;
            t = timekeeper;
            timekeeper = null;
            d = dispatcher;
        }
        if (t != null) {
            LockSupport.unpark(t);
            try {
                t.join(5_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (d != null)
            d.flush(ObservableConcurrentHashMap.DESTROY_FLUSH_NANOS);   // once, for every cache
        List<CacheImpl<?,?>> all = new ArrayList<>(caches.values());
        Throwable failure = null;
        for (var c : all) {
            try {
                destroy(c, false, false);
            } catch (Error err) {           // a listener's Error: still destroy the rest
                failure = ListenerSupport.first(failure, err);
            }
        }
        if (d != null)
            d.shutdown(5_000_000_000L);
        if (failure != null)
            ObservableConcurrentHashMap.rethrowListenerFailure(failure);
    }

    /**
     * Waits until every event queued for {@link Delivery#ASYNC} listeners
     * before this call has been delivered. Returns true at once if no such
     * listener was ever registered, or when called from a dispatcher thread.
     *
     * @return false if the timeout elapsed first
     */
    public boolean flushEvents(Duration timeout) {
        EventDispatcher d;
        synchronized (lifecycle) {
            d = dispatcher;
        }
        return d == null || d.flush(timeout.toNanos());
    }

    private EventDispatcher eventDispatcher() {
        synchronized (lifecycle) {
            if (closed)
                return null;
            if (dispatcher == null)
                dispatcher = new EventDispatcher(config.name(), config.eventThreads(),
                                                 config.eventQueueCapacity());
            return dispatcher.ensureStarted() ? dispatcher : null;
        }
    }

    /** True once {@link #close()} was called; a closed factory creates no caches. */
    public boolean isClosed() {
        return closed;
    }

    /**
     * One timekeeper pass on the calling thread: publishes the cached
     * tick and, at a tick boundary or while work is left, drains every
     * cache once with its normal budget.
     *
     * @return true if some cache still has due work
     * @throws IllegalStateException unless the timekeeper mode is MANUAL
     */
    public boolean runTimekeeper() {
        if (config.timekeeper() != FactoryConfig.TimekeeperMode.MANUAL)
            throw new IllegalStateException("timekeeper mode is " + config.timekeeper());
        return pass();
    }

    // ---------------- timekeeper

    private void wheelCreated(ObservableConcurrentHashMap<?,?> map) {
        if (clock == null)
            return;
        addTimed(map);
        publishTick();                      // before any deadline is compared with it
        if (config.timekeeper() == FactoryConfig.TimekeeperMode.THREAD) {
            synchronized (lifecycle) {
                if (timekeeper == null && !closed) {
                    var t = new Thread(this::timekeeperLoop, config.name() + "-timekeeper");
                    t.setDaemon(true);
                    timekeeper = t;
                    t.start();
                }
            }
        }
    }

    /**
     * Adds map to the timekeeper's work list once, by identity, unless it
     * is a destroyed cache. A stale reference to a destroyed cache still
     * works as a detached map, and its first TTL write must not put it
     * back on the list, where it would stay until close(). destroy() sets
     * the flag before it removes the cache under this same lock, so either
     * this sees the flag or destroy() removes what this added.
     */
    private void addTimed(ObservableConcurrentHashMap<?,?> map) {
        synchronized (timed) {
            if (map instanceof CacheImpl<?,?> c && c.isDestroyed())
                return;
            for (var m : timed)
                if (m == map)
                    return;
            timed.add(map);
        }
    }

    private int publishTick() {
        var t = ObservableConcurrentHashMap.tickAt(ticker.read(), origin);
        if (clock.tick != t)
            clock.tick = t;
        return t;
    }

    private boolean pass() {
        var t = publishTick();
        var more = false;
        var failed = false;
        if (t != lastCleanupTick || workLeft) {
            for (var m : timed) {   // round robin: one budget each
                try {
                    more |= m.timekeeperDrain();
                } catch (RuntimeException | Error ex) {   // e.g. a listener's Error: other caches go on
                    LOG.log(System.Logger.Level.WARNING, "timekeeper drain failed", ex);
                    failed = true;                        // that drain stopped early: come back
                }
            }
            lastCleanupTick = t;
        }
        // A failed drain is retried on the next pass, but only after the usual
        // park: a failure that repeats must not turn this loop into a busy spin.
        workLeft = more || failed;
        return more;
    }

    private void timekeeperLoop() {
        final var interval = config.clockInterval().toNanos();
        while (!closed) {
            boolean more;
            try {
                more = pass();
            } catch (Throwable ex) {
                LOG.log(System.Logger.Level.ERROR, "timekeeper pass failed", ex);
                more = false;
            }
            if (!more)
                LockSupport.parkNanos(this, interval);
        }
    }
}
