package switchx.research.samples.ratelimit;

import java.time.Duration;

import switchx.research.ObservableConcurrentHashMap;
import switchx.research.Ticker;

/**
 * Per-client rate limiter: at most {@code limit} requests per client in each
 * fixed time window (for example 100 requests per minute per API key).
 *
 * <p>The counter for a client in window {@code w} lives under the key
 * {@code client#w} and is bumped with one atomic {@code merge}, which locks a
 * single bin, so clients never contend with each other. The same pattern is
 * used with Redis ({@code INCR key; EXPIRE key}).
 *
 * <p><b>Why a TTL:</b> without it every window of every client would stay in
 * memory forever. Each counter gets a TTL of two windows (the current one plus
 * slack for requests that arrive right at a window boundary) and is then
 * removed by the map itself. Memory stays proportional to the clients active
 * in the last two windows, with no cleanup job.
 *
 * <p>A standalone map (no {@code CacheFactory}) is enough here: expiry
 * maintenance runs on the calling threads, a little at a time.
 */
public final class FixedWindowRateLimiter {

    private final ObservableConcurrentHashMap<String, Integer> counters;
    private final Ticker ticker;
    private final long windowNanos;
    private final int limit;

    public FixedWindowRateLimiter(int limit, Duration window) {
        this(limit, window, Ticker.system());
    }

    /** With an explicit clock, for tests. */
    public FixedWindowRateLimiter(int limit, Duration window, Ticker ticker) {
        if (limit <= 0 || window.isZero() || window.isNegative())
            throw new IllegalArgumentException("limit and window must be positive");
        this.limit = limit;
        this.windowNanos = window.toNanos();
        this.ticker = ticker;
        // default TTL for every counter: two windows
        this.counters = new ObservableConcurrentHashMap<>(1024, window.multipliedBy(2), ticker);
    }

    /** Counts one request; true if the client is still within its limit. */
    public boolean tryAcquire(String client) {
        long window = Math.floorDiv(ticker.read(), windowNanos);
        int used = counters.merge(client + '#' + window, 1, Integer::sum);
        return used <= limit;
    }

    /** Requests the client has made in the current window. */
    public int used(String client) {
        long window = Math.floorDiv(ticker.read(), windowNanos);
        return counters.getOrDefault(client + '#' + window, 0);
    }

    /** Counters still held (current and previous windows). */
    public long trackedCounters() {
        return counters.mappingCount();
    }
}
