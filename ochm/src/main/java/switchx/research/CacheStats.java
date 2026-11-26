package switchx.research;

/**
 * A snapshot of one cache's statistics (decision D13: {@code stats()} now,
 * JMX later).
 *
 * @param name           the cache name
 * @param size           current mapping count (may include expired entries not yet removed)
 * @param expiry         expiry counters
 * @param rejectedEvents events not delivered to {@link Delivery#ASYNC} listeners
 *                       because a dispatcher queue was full (decision D8); each
 *                       was reported to the listener through {@code rejectItem}
 */
public record CacheStats(String name, long size, ExpiryStats expiry, long rejectedEvents) {
}
