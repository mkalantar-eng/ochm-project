package switchx.research.samples.sessions;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

import switchx.research.Cache;
import switchx.research.CacheConfig;
import switchx.research.CacheFactory;
import switchx.research.Delivery;
import switchx.research.MapEvent;
import switchx.research.MapListener;

/**
 * HTTP-style session store with an idle timeout.
 *
 * <ul>
 *   <li><b>Idle timeout (sliding expiry):</b> every request that uses a session
 *       pushes its deadline out again with {@link Cache#setTtl}. A session nobody
 *       touches for {@code idleTimeout} expires by itself; no sweeper thread or
 *       "last access" bookkeeping is needed.</li>
 *   <li><b>Cleanup when a session ends:</b> a listener sees every deleted session,
 *       whether the user logged out ({@code EXPLICIT}) or the session timed out
 *       ({@code EXPIRED}), and runs {@code onEnd} (release locks, write an audit
 *       record, ...). It is registered {@link Delivery#ASYNC}, so slow cleanup runs
 *       on the factory's event threads and never delays a request.</li>
 * </ul>
 */
public final class SessionStore {

    /** A session: its user and mutable attributes (thread-safe). */
    public record Session(String id, String user, Map<String, String> attributes) {
        Session(String id, String user) { this(id, user, new ConcurrentHashMap<>()); }
    }

    /** Why a session ended. */
    public enum EndReason { LOGOUT, TIMEOUT }

    private final Cache<String, Session> sessions;
    private final Duration idleTimeout;

    /**
     * @param factory     owns the cache, its timekeeper and event threads
     * @param idleTimeout how long an unused session lives
     * @param onEnd       called once per ended session, on an event thread
     */
    public SessionStore(CacheFactory factory, Duration idleTimeout, BiConsumer<Session, EndReason> onEnd) {
        this.idleTimeout = idleTimeout;
        this.sessions = factory.getCache("sessions",
            CacheConfig.<String, Session>builder().defaultTtl(idleTimeout).build());
        sessions.addMapListener(new MapListener<>() {
            @Override public void entryDeleted(MapEvent<String, Session> e) {
                onEnd.accept(e.getOldValue(), e.isExpired() ? EndReason.TIMEOUT : EndReason.LOGOUT);
            }
        }, false, Delivery.ASYNC);
    }

    /** Logs a user in: a new session that lives for the idle timeout. */
    public Session login(String user) {
        Session s = new Session(UUID.randomUUID().toString(), user);
        sessions.put(s.id(), s);                       // default TTL = idleTimeout
        return s;
    }

    /**
     * Looks a session up for a request and keeps it alive. Empty if the
     * session never existed, was logged out, or timed out.
     */
    public Optional<Session> touch(String sessionId) {
        Session s = sessions.get(sessionId);
        // setTtl fails if the session expired or was removed after the get:
        // then it is gone, exactly as if the get had missed.
        if (s == null || !sessions.setTtl(sessionId, idleTimeout))
            return Optional.empty();
        return Optional.of(s);
    }

    /** Ends a session now; the listener reports it as LOGOUT. */
    public boolean logout(String sessionId) {
        return sessions.remove(sessionId) != null;
    }

    /**
     * Sessions in the store. Timed-out sessions are invisible to
     * {@link #touch} at once, and leave this count at the next cleanup
     * (the factory's timekeeper runs one every ~268 ms tick).
     */
    public long activeSessions() {
        return sessions.mappingCount();
    }
}
