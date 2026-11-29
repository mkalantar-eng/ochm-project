package org.ochm;

/**
 * A named cache created by a {@link CacheFactory} (design §11): an
 * {@link ExpiringMap} with change events, plus its name, configuration and
 * statistics. Each cache is fully independent: its own table, expiry
 * index, listeners and statistics. The factory's threads serve it:
 * <ul>
 * <li>with a timekeeper ({@link FactoryConfig.TimekeeperMode#THREAD}),
 *     reads of TTL entries use the factory's cached tick instead of the
 *     system clock, and expired entries are removed even when the cache is
 *     idle;</li>
 * <li>{@link Delivery#ASYNC} listeners run on the factory's dispatcher
 *     threads.</li>
 * </ul>
 * The {@code addMapListener}/{@code addKeyListener} forms without a
 * {@link Delivery} use the configuration's
 * {@link CacheConfig#defaultDelivery()}.
 */
public interface Cache<K,V> extends ExpiringMap<K,V> {

    /** The name this cache was created with. */
    String name();

    /** The factory that created this cache. */
    CacheFactory factory();

    /** The configuration this cache was created with. */
    CacheConfig<K,V> config();

    /** True once {@link CacheFactory#destroyCache} or {@link CacheFactory#close} removed it. */
    boolean isDestroyed();

    /** A snapshot of this cache's statistics. */
    CacheStats stats();
}
