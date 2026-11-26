package switchx.research;

import java.util.EventListener;

/**
 * Receives change events from a {@link ObservableConcurrentHashMap} (design §7).
 * Shaped like Coherence's {@code MapListener}, but not bound to its
 * names or semantics (decision D4). All methods default to doing nothing.
 *
 * <p>Events are fired for writes (inserts and updates), explicit removals
 * and expiry; never for reads. An expiry arrives as
 * {@link #entryDeleted} with {@link MapEvent#isExpired()} true, when the
 * entry is physically removed (design §5.5), exactly once per entry.
 *
 * <p>Exceptions thrown by a listener are logged and never break the map
 * operation.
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
    default void entriesCleared(ObservableConcurrentHashMap<K,V> source) {}

    /**
     * An event for this listener was <em>not</em> delivered because its
     * asynchronous delivery queue was full (decision D8). Called on the
     * writing thread, outside any lock; it must be cheap. The listener now
     * has a gap in its event stream for {@code event.getKey()}.
     */
    default void rejectItem(MapEvent<K,V> event) {}

    /**
     * The map was destroyed by its {@code CacheFactory}: it was cleared
     * without per-entry events and this listener was removed.
     */
    default void cacheDestroyed(ObservableConcurrentHashMap<K,V> source) {}
}
