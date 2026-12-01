package org.ochm;

import java.util.EventListener;

/**
 * Receives change events from an {@link ObservableMap} (design §10).
 * Shaped like Coherence's {@code MapListener}, but not bound to its
 * names or semantics (decision D4). All methods default to doing nothing.
 *
 * <p>Events are fired for writes (inserts and updates), explicit removals
 * and expiry; never for reads. An expiry arrives as
 * {@link #entryDeleted} with {@link MapEvent#isExpired()} true, when the
 * entry is physically removed (design §9.7), exactly once per entry.
 *
 * <p>A {@code RuntimeException} thrown by a listener is logged and never
 * breaks the map operation. An {@code Error} is held back until the
 * operation is complete (every other listener notified, the entry indexed
 * and counted), then rethrown to the thread that made the change; on the
 * timekeeper and event threads it is logged.
 */
public interface MapListener<K,V> extends EventListener {

    /** An entry was added (including over an expired entry). */
    default void entryInserted(MapEvent<K,V> event) {}

    /** A live entry's value was replaced. */
    default void entryUpdated(MapEvent<K,V> event) {}

    /** An entry was removed explicitly or because it expired. */
    default void entryDeleted(MapEvent<K,V> event) {}

    /**
     * The map was cleared and was configured with
     * {@link ClearEvents#CLEARED}: one call per {@code clear()} instead of
     * one deletion event per entry (decision D6).
     */
    default void entriesCleared(ObservableMap<K,V> source) {}

    /**
     * Something was <em>not</em> done, for one of two reasons, which
     * {@code event.getCause()} tells apart. Called on the writing thread,
     * outside any lock, in every delivery mode; it must be cheap.
     * <ul>
     *   <li>{@link MapEvent.Cause#MAP_FULL}: the map was at its maximum size
     *       ({@code setMaxSize}, {@code CacheConfig.maxSize}), so the insert
     *       described by the event was dropped. Nothing was stored, and the
     *       caller saw an ordinary result (null). Sent to every listener
     *       registered for the key.</li>
     *   <li>any other cause: an event for this listener was not delivered
     *       because its asynchronous delivery queue was full (decision D8).
     *       The listener now has a gap in its event stream for
     *       {@code event.getKey()}.</li>
     * </ul>
     */
    default void rejectItem(MapEvent<K,V> event) {}

    /**
     * The map was destroyed by its {@code CacheFactory}: it was cleared
     * without per-entry events and this listener was removed.
     */
    default void cacheDestroyed(ObservableMap<K,V> source) {}
}
