package org.ochm;

import java.util.Objects;

/**
 * A change to one entry of an {@link ObservableMap}. Lite
 * registrations receive events whose old and new values are null.
 */
public final class MapEvent<K,V> {

    /** {@link #getId()} of an insertion. */
    public static final int ENTRY_INSERTED = 1;
    /** {@link #getId()} of an update. */
    public static final int ENTRY_UPDATED  = 2;
    /** {@link #getId()} of a removal or an expiry. */
    public static final int ENTRY_DELETED  = 3;

    /** Why the change happened. */
    public enum Cause {
        /** A caller's operation (put, remove, compute, clear, ...). */
        EXPLICIT,
        /** The entry's time-to-live ran out. */
        EXPIRED,
        /**
         * The map was at its maximum size, so an insert was dropped. Only
         * {@link MapListener#rejectItem} receives such events, with id
         * {@link #ENTRY_INSERTED}: the key and the value that was not stored
         * (null if it was never computed, as in a refused computeIfAbsent).
         */
        MAP_FULL
    }

    private final ObservableConcurrentHashMap<K,V> source;
    private final int id;
    private final K key;
    private final V oldValue;
    private final V newValue;
    private final Cause cause;

    MapEvent(ObservableConcurrentHashMap<K,V> source, int id, K key,
             V oldValue, V newValue, Cause cause) {
        this.source = source;
        this.id = id;
        this.key = key;
        this.oldValue = oldValue;
        this.newValue = newValue;
        this.cause = cause;
    }

    /** The same event without values, for lite registrations. */
    MapEvent<K,V> lite() {
        return new MapEvent<>(source, id, key, null, null, cause);
    }

    /** The map that changed. */
    public ObservableMap<K,V> getSource() { return source; }

    /** The implementation behind getSource(), for this package. */
    ObservableConcurrentHashMap<K,V> map() { return source; }
    /** {@link #ENTRY_INSERTED}, {@link #ENTRY_UPDATED} or {@link #ENTRY_DELETED}. */
    public int getId() { return id; }
    /** The key of the changed entry. */
    public K getKey() { return key; }
    /** The previous value; null for inserts and for lite registrations. */
    public V getOldValue() { return oldValue; }
    /** The new value; null for deletes and for lite registrations. */
    public V getNewValue() { return newValue; }
    /** Why the change happened. */
    public Cause getCause() { return cause; }
    /** True if the map, not a caller, caused the change (Coherence naming): an expiry. */
    public boolean isSynthetic() { return cause == Cause.EXPIRED; }
    /** True for the deletion of an expired entry. */
    public boolean isExpired() { return cause == Cause.EXPIRED; }
    /** True for an insert dropped because the map was at its maximum size. */
    public boolean isMapFull() { return cause == Cause.MAP_FULL; }

    @Override
    public String toString() {
        var type = switch (id) {
            case ENTRY_INSERTED -> "INSERTED";
            case ENTRY_UPDATED -> "UPDATED";
            default -> "DELETED";
        };
        return "MapEvent{" + type + (cause == Cause.EXPLICIT ? "" : "(" + cause + ")")
            + ", key=" + key + ", old=" + oldValue + ", new=" + newValue + "}";
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof MapEvent<?,?> e && id == e.id && cause == e.cause
            && source == e.source && Objects.equals(key, e.key)
            && Objects.equals(oldValue, e.oldValue)
            && Objects.equals(newValue, e.newValue);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, key, oldValue, newValue, cause);
    }
}
