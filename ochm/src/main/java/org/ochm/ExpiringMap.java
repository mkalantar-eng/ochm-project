package org.ochm;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeUnit;

/**
 * An {@link ObservableMap} whose entries can expire (design §4–§9). Each
 * entry has its own time-to-live, counted from its last write
 * (expire-after-write); the map has a default TTL, which may be
 * {@link #EXPIRY_NEVER}. Implemented by {@link ObservableConcurrentHashMap}
 * and extended by {@link Cache}; program against this interface to use
 * either.
 *
 * <p><b>What a TTL means.</b>
 * <ul>
 * <li>Deadlines are kept in ticks of 2<sup>28</sup> ns (about 268 ms) and
 *     rounded up: an entry is never treated as expired before its TTL has
 *     passed, and becomes invisible at the first tick boundary at or after
 *     that, so at most one tick late (on a factory cache, reads use the
 *     timekeeper's cached tick, which can add up to one clock interval, or
 *     more if the timekeeper is delayed; never earlier).</li>
 * <li>An expired entry is invisible at once to every read ({@code get},
 *     {@code containsKey}, iteration, bulk operations), and every write
 *     treats it as absent.</li>
 * <li>It is physically removed by the write that meets it, by maintenance
 *     that writers run when a tick passes (bounded per call), by
 *     {@link #expireNow()}, or by a factory's timekeeper thread. Until then
 *     {@code size()} and {@code mappingCount()} may still count it.</li>
 * <li>Its removal is reported to listeners exactly once, as
 *     {@link MapListener#entryDeleted} with {@link MapEvent#isExpired()}
 *     true.</li>
 * </ul>
 *
 * <p><b>TTL on update.</b> A write without a TTL argument ({@code put},
 * {@code replace}, {@code compute}, {@code merge}, ...) gives the entry the
 * map's default TTL again, counted from now. The forms below take an
 * explicit TTL; {@link #KEEP_TTL} keeps an existing entry's deadline, and a
 * zero or negative TTL means "already expired": nothing is inserted and an
 * existing live entry is removed as expired.
 *
 * <p>Reads never cause events, and never extend a TTL (there is no
 * expire-after-access).
 */
public interface ExpiringMap<K,V> extends ObservableMap<K,V> {

    /** TTL argument meaning "this entry never expires" (compared with {@code equals}). */
    Duration EXPIRY_NEVER = ChronoUnit.FOREVER.getDuration();

    /**
     * TTL argument meaning "keep the existing entry's deadline"; a new
     * entry gets the map's default TTL.
     */
    Duration KEEP_TTL = Duration.ofSeconds(Long.MAX_VALUE, 999_999_998L);

    /**
     * Maps key to value with the given time-to-live, counted from now.
     *
     * @param ttl a positive TTL; {@link #EXPIRY_NEVER}; {@link #KEEP_TTL}
     *        to keep an existing entry's deadline; or zero/negative,
     *        meaning already expired: nothing is inserted and an existing
     *        entry is removed
     * @return the previous value, or null if there was no live mapping
     * @throws NullPointerException if any argument is null
     */
    V put(K key, V value, Duration ttl);

    /**
     * As {@link #putIfAbsent(Object, Object)}, giving a new entry the
     * given TTL. An expired entry counts as absent. With a zero or
     * negative TTL nothing is inserted.
     *
     * @return the current live value, or null if there was none
     * @throws NullPointerException if any argument is null
     */
    V putIfAbsent(K key, V value, Duration ttl);

    /**
     * As {@link #replace(Object, Object)}, with the given TTL for the
     * replaced entry. A zero or negative TTL removes the entry.
     *
     * @return the previous value, or null if there was no live mapping
     * @throws NullPointerException if any argument is null
     */
    V replace(K key, V value, Duration ttl);

    /**
     * As {@link #replace(Object, Object, Object)}, with the given TTL for
     * the replaced entry. A zero or negative TTL removes the entry.
     *
     * @return true if the value was replaced
     * @throws NullPointerException if any argument is null
     */
    boolean replace(K key, V oldValue, V newValue, Duration ttl);

    /**
     * Returns the remaining time-to-live of key's live entry (rounded up
     * to the expiry tick), {@link #EXPIRY_NEVER} if it never expires, or
     * null if there is no live entry.
     *
     * @throws NullPointerException if key is null
     */
    Duration getTtl(Object key);

    /**
     * Changes the time-to-live of key's live entry without changing its
     * value, counted from now. A zero or negative TTL expires the entry now
     * (it is removed); {@link #KEEP_TTL} changes nothing. Fires no event
     * unless the entry is removed.
     *
     * @return true if a live entry was found
     * @throws NullPointerException if any argument is null
     */
    boolean setTtl(K key, Duration ttl);

    /** Returns this map's default time-to-live, or {@link #EXPIRY_NEVER}. */
    Duration defaultTtl();

    /**
     * The number of mappings as a long. May count expired entries not yet
     * removed: like every read, it runs only the lock-free part of due
     * maintenance; removal is left to writes, the timekeeper and
     * {@link #expireNow()}.
     */
    long mappingCount();

    /**
     * Removes every entry whose deadline has passed, on this thread (as
     * Coherence's {@code evict()} or Caffeine's {@code cleanUp()}). Waits
     * for a concurrent drain to finish first, so it must not be called
     * from a compute function or a {@link Delivery#SYNC_UNDER_LOCK}
     * listener (that drain may wait for the bin lock the caller holds).
     * Returns 0 at once when called from a listener inside a drain.
     *
     * @return the number of entries removed by this call
     */
    int expireNow();

    /**
     * As {@link #expireNow()}, visiting at most budget index nodes in each
     * of the map's expiry shards (one per four CPUs, at least one); the
     * rest is left for later calls.
     *
     * @return the number of entries removed
     * @throws IllegalArgumentException if budget is not positive
     */
    int expireNow(int budget);

    /**
     * Returns how long until the earliest indexed entry may be due, for
     * scheduling {@link #expireNow()}: 0 if work is due now, or
     * {@code Long.MAX_VALUE} if nothing is indexed. The answer may be
     * early (an entry far in the future can share a wheel slot with a
     * nearer tick), never late. Never waits: while another thread runs
     * maintenance it returns 0, so it is safe anywhere.
     *
     * @throws NullPointerException if unit is null
     */
    long nextExpiryDelay(TimeUnit unit);

    /** Returns a snapshot of this map's expiry counters (design §9.6). */
    ExpiryStats expiryStats();

    /**
     * The maximum size, or 0 if there is none (design §10.9). While the
     * map holds at least this many entries, a write that would add one
     * is dropped: it stores nothing, returns as if the key had been
     * absent, and listeners get {@link MapListener#rejectItem} with cause
     * {@link MapEvent.Cause#MAP_FULL}. Nothing is evicted. Approximate
     * under concurrent inserts: the map can go over by a few entries per
     * writing thread. The default (for implementations without a
     * limit) returns 0.
     */
    default long maxSize() { return 0L; }

    /** Inserts dropped because the map was at its maximum size; the default returns 0. */
    default long rejectedInsertCount() { return 0L; }
}
