package org.ochm;

import java.util.concurrent.ConcurrentMap;

/**
 * A concurrent map that reports its changes to {@link MapListener}s
 * (design §10). Listener callbacks see the map through this interface, so
 * listeners do not depend on the implementation class. It is extended by
 * {@link ExpiringMap} (and so by {@link Cache}) and implemented by
 * {@link ObservableConcurrentHashMap}.
 */
public interface ObservableMap<K,V> extends ConcurrentMap<K,V> {

    /**
     * Registers a listener for every entry, with standard events. On a
     * standalone map the delivery is {@link Delivery#SYNC_AFTER_LOCK};
     * on a {@link Cache} it is the cache configuration's default delivery.
     *
     * @throws NullPointerException if listener is null
     */
    void addMapListener(MapListener<? super K, ? super V> listener);

    /**
     * Registers a listener for every entry. Registering the same listener
     * again replaces its options.
     *
     * @param lite true to receive events without old and new values
     * @param delivery when and where the listener runs
     * @throws NullPointerException if listener or delivery is null
     * @throws IllegalStateException for {@link Delivery#ASYNC} on a map
     *         that has no event dispatcher (not created by a CacheFactory,
     *         or its factory is closed)
     */
    void addMapListener(MapListener<? super K, ? super V> listener, boolean lite, Delivery delivery);

    /**
     * Registers a listener for one key, with standard events and the
     * default delivery (as {@link #addMapListener(MapListener)}).
     *
     * @throws NullPointerException if listener or key is null
     */
    void addKeyListener(MapListener<? super K, ? super V> listener, K key);

    /**
     * Registers a listener for one key.
     *
     * @throws NullPointerException if any argument is null
     * @throws IllegalStateException as for {@link #addMapListener(MapListener, boolean, Delivery)}
     */
    void addKeyListener(MapListener<? super K, ? super V> listener, K key, boolean lite, Delivery delivery);

    /** Removes an all-entries registration of listener, if present. */
    void removeMapListener(MapListener<? super K, ? super V> listener);

    /** Removes listener's registration for key, if present. */
    void removeKeyListener(MapListener<? super K, ? super V> listener, K key);

    /** Sets what clear() reports to listeners (decision D6); default {@link ClearEvents#NONE}. */
    void setClearEvents(ClearEvents mode);

    /** What clear() reports to listeners. */
    ClearEvents getClearEvents();
}
