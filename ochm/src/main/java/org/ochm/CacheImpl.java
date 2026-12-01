package org.ochm;

import java.io.NotSerializableException;
import java.io.ObjectStreamException;

/**
 * A factory-owned cache: the map itself (a subclass, so there is no
 * wrapper and no extra call per operation), plus its name and config.
 */
final class CacheImpl<K,V> extends ObservableConcurrentHashMap<K,V> implements Cache<K,V> {
    private static final long serialVersionUID = 1L;

    private final transient String name;
    private final transient CacheFactory factory;
    private final transient CacheConfig<K,V> config;
    private transient volatile boolean destroyed;

    @SuppressWarnings("this-escape")
    CacheImpl(String name, CacheFactory factory, CacheConfig<K,V> config,
              Ticker ticker, long origin, TickClock clock, CacheHooks hooks, int callerDrainLag,
              int eventSeed) {
        super(config.initialCapacity(), ttlCode(config.defaultTtl()), ticker, origin);
        this.name = name;
        this.factory = factory;
        this.config = config;
        this.cachedClock = clock;
        this.hooks = hooks;
        this.callerDrainLag = callerDrainLag;
        this.eventSeed = eventSeed;
        this.drainNodeBudget = config.drainNodeBudget();
        this.drainTimeBudget = config.drainTimeBudget().toNanos();
        this.wheelSlots = config.wheelSlots();
        this.expiryShards = config.expiryShards();
        setMaxSize(config.maxSize());
        setClearEvents(config.clearEvents());
    }

    @Override public String name() { return name; }
    @Override public CacheFactory factory() { return factory; }
    @Override public CacheConfig<K,V> config() { return config; }
    @Override public boolean isDestroyed() { return destroyed; }

    @Override
    public CacheStats stats() {
        return new CacheStats(name, mappingCountNoDrain(), expiryStats(), rejectedEventCount());
    }

    @Override
    public void addMapListener(MapListener<? super K, ? super V> listener) {
        addMapListener(listener, false, config.defaultDelivery());
    }

    @Override
    public void addKeyListener(MapListener<? super K, ? super V> listener, K key) {
        addKeyListener(listener, key, false, config.defaultDelivery());
    }

    /**
     * Marks this cache destroyed. The factory calls it before taking the
     * cache off its timekeeper list, so that a later first TTL write
     * through a stale reference cannot put it back (CacheFactory.addTimed);
     * the factory then releases the contents with destroy(...).
     */
    void markDestroyed() {
        destroyed = true;
    }

    /** Caches belong to their factory; copy into a plain map to serialize contents. */
    private Object writeReplace() throws ObjectStreamException {
        throw new NotSerializableException("Cache '" + name + "' belongs to a CacheFactory");
    }

    @Override
    public String toString() {
        return "Cache[" + name + "]" + super.toString();
    }
}
