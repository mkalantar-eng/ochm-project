package switchx.research;

/** When and on which thread a listener receives its events (design §7.3, §7.5). */
public enum Delivery {
    /**
     * Mode B, the default (decision D7): on the writing thread, right
     * after the bin lock is released. Events caused by a listener's own
     * writes are queued and delivered after it returns, never nested.
     * Events for the same key from different threads may arrive in
     * either order.
     */
    SYNC_AFTER_LOCK,
    /**
     * Mode A: on the writing thread while it still holds the bin lock.
     * Strict per-key order. The listener must be fast and must not use
     * the map: a slow listener stalls every operation on that bin.
     */
    SYNC_UNDER_LOCK,
    /**
     * Mode D: on a factory-owned dispatcher thread, in per-key order.
     * Requires a map created by a {@code CacheFactory}. When the queue is
     * full the event is rejected and {@link MapListener#rejectItem} is
     * called instead (decision D8).
     */
    ASYNC
}
