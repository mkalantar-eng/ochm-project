package switchx.research;

import java.time.Duration;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

/**
 * A named cache created by a {@link CacheFactory}: a {@link ObservableConcurrentHashMap}
 * with entry expiry and change events (design §11). Each cache is fully
 * independent: its own table, expiry index, listeners and statistics.
 */
public interface Cache<K,V> extends ConcurrentMap<K,V> {

    String name();

    CacheFactory factory();

    CacheConfig<K,V> config();

    /** True once {@link CacheFactory#destroyCache} or {@link CacheFactory#close} removed it. */
    boolean isDestroyed();

    CacheStats stats();

    /** The number of mappings as a long (may include expired entries not yet removed). */
    long mappingCount();

    // expiry (design §6)
    V put(K key, V value, Duration ttl);
    V putIfAbsent(K key, V value, Duration ttl);
    V replace(K key, V value, Duration ttl);
    boolean replace(K key, V oldValue, V newValue, Duration ttl);
    Duration getTtl(Object key);
    boolean setTtl(K key, Duration ttl);
    Duration defaultTtl();
    int expireNow();
    int expireNow(int budget);
    long nextExpiryDelay(TimeUnit unit);
    ExpiryStats expiryStats();

    // events (design §7); the one-argument forms use the config's default delivery
    void addMapListener(MapListener<? super K, ? super V> listener);
    void addMapListener(MapListener<? super K, ? super V> listener, boolean lite, Delivery delivery);
    void addKeyListener(MapListener<? super K, ? super V> listener, K key);
    void addKeyListener(MapListener<? super K, ? super V> listener, K key, boolean lite, Delivery delivery);
    void removeMapListener(MapListener<? super K, ? super V> listener);
    void removeKeyListener(MapListener<? super K, ? super V> listener, K key);
    ClearEvents getClearEvents();
}
