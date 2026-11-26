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
     * Mode D: on one of the factory's dispatcher threads (design §7.5).
     * Requires a map created by a {@code CacheFactory}.
     * <ul>
     * <li>Events of one key of one cache are delivered in the order of the
     *     writes, by one thread; different keys run in parallel on the
     *     factory's {@link FactoryConfig#eventThreads()} threads.</li>
     * <li>The writer only enqueues; it never waits for the listener. When
     *     the queue is full the event is rejected, and
     *     {@link MapListener#rejectItem} is called with it on the writing
     *     thread instead (decision D8).</li>
     * <li>{@code entriesCleared} is called on the clearing thread and is not
     *     ordered with events still queued; {@code cacheDestroyed} comes after
     *     the cache's queued events (up to 5 s).</li>
     * <li>Events queued before a listener is removed may still be delivered
     *     after the removal.</li>
     * </ul>
     * Use it for slow listeners (I/O, logging); for cheap ones
     * {@link #SYNC_AFTER_LOCK} is faster.
     */
    ASYNC
}
