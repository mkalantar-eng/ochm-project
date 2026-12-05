package org.ochm;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Queue;

/**
 * Immutable snapshot of a map's listener registrations, replaced on every
 * add or remove (copy-on-write: registration is rare, event dispatch is
 * hot). Holds all-entry registrations and per-key registrations.
 */
final class ListenerSupport {

    static final System.Logger LOG = System.getLogger(ObservableConcurrentHashMap.class.getName());

    static final class Registration {
        final MapListener<?,?> listener;
        final boolean lite;
        final Delivery delivery;

        Registration(MapListener<?,?> listener, boolean lite, Delivery delivery) {
            this.listener = listener;
            this.lite = lite;
            this.delivery = delivery;
        }
    }

    static final Registration[] NONE = new Registration[0];
    static final ListenerSupport EMPTY = new ListenerSupport(NONE, Map.of());

    final Registration[] all;
    final Map<Object, Registration[]> byKey;
    /** Some registration needs the under-lock hook (modes A and D). */
    final boolean hasLocked;
    /** Some registration is delivered after the bin lock (mode B). */
    final boolean hasAfter;
    /** Some registration is delivered under the bin lock (mode A). */
    final boolean hasUnderLock;
    /** Some registration is delivered by the factory's dispatchers (mode D). */
    final boolean hasAsync;

    private ListenerSupport(Registration[] all, Map<Object, Registration[]> byKey) {
        this.all = all;
        this.byKey = byKey;
        var modes = modesOf(all);                 // bit per Delivery ordinal
        for (var rs : byKey.values())
            modes |= modesOf(rs);
        this.hasAfter = (modes & bit(Delivery.SYNC_AFTER_LOCK)) != 0;
        this.hasUnderLock = (modes & bit(Delivery.SYNC_UNDER_LOCK)) != 0;
        this.hasAsync = (modes & bit(Delivery.ASYNC)) != 0;
        this.hasLocked = hasUnderLock || hasAsync;
    }

    private static int bit(Delivery d) {
        return 1 << d.ordinal();
    }

    private static int modesOf(Registration[] regs) {
        var m = 0;
        for (var r : regs)
            m |= bit(r.delivery);
        return m;
    }

    /** True if some registration in regs uses the given mode. */
    static boolean any(Registration[] regs, Delivery mode) {
        for (var r : regs)
            if (r.delivery == mode)
                return true;
        return false;
    }

    boolean isEmpty() {
        return all.length == 0 && byKey.isEmpty();
    }

    /** Registrations interested in key: all-entry ones, then per-key ones. */
    Registration[] match(Object key) {
        if (byKey.isEmpty())
            return all;
        var k = byKey.get(key);
        if (k == null)
            return all;
        if (all.length == 0)
            return k;
        var r = Arrays.copyOf(all, all.length + k.length);
        System.arraycopy(k, 0, r, all.length, k.length);
        return r;
    }

    /** Every registration once per listener, for entriesCleared. */
    Registration[] everyone() {
        if (byKey.isEmpty())
            return all;
        var m = new LinkedHashMap<MapListener<?,?>, Registration>();
        for (var r : all) m.putIfAbsent(r.listener, r);
        for (var rs : byKey.values())
            for (var r : rs) m.putIfAbsent(r.listener, r);
        return m.values().toArray(NONE);
    }

    /** Adds or replaces (same listener, same scope) a registration. */
    ListenerSupport with(Object key, Registration reg) {
        if (key == null)
            return new ListenerSupport(put(all, reg), byKey);
        var m = new HashMap<>(byKey);
        m.put(key, put(m.getOrDefault(key, NONE), reg));
        return new ListenerSupport(all, Map.copyOf(m));
    }

    /** Removes listener from the given scope (key null: all-entry scope). */
    ListenerSupport without(Object key, MapListener<?,?> listener) {
        if (key == null)
            return new ListenerSupport(remove(all, listener), byKey);
        var cur = byKey.get(key);
        if (cur == null)
            return this;
        var m = new HashMap<>(byKey);
        var next = remove(cur, listener);
        if (next.length == 0) m.remove(key); else m.put(key, next);
        return new ListenerSupport(all, Map.copyOf(m));
    }

    private static Registration[] put(Registration[] a, Registration reg) {
        for (var i = 0; i < a.length; i++)
            if (a[i].listener == reg.listener) {
                var c = a.clone();
                c[i] = reg;
                return c;
            }
        var c = Arrays.copyOf(a, a.length + 1);
        c[a.length] = reg;
        return c;
    }

    private static Registration[] remove(Registration[] a, MapListener<?,?> l) {
        for (var i = 0; i < a.length; i++)
            if (a[i].listener == l) {
                var c = new Registration[a.length - 1];
                System.arraycopy(a, 0, c, 0, i);
                System.arraycopy(a, i + 1, c, i, a.length - i - 1);
                return c;
            }
        return a;
    }

    // ---------------- delivery

    /*
     * Listener failures. A RuntimeException is logged and forgotten. An Error
     * (AssertionError, StackOverflowError, OutOfMemoryError, ...) is returned
     * instead of thrown: the other listeners still get the event, the map
     * finishes the write's bookkeeping (indexing, counting, removal), and only
     * then rethrows it to the thread that made the change. Thrown at once, it
     * left entries never indexed for expiry (never removed) and counts wrong.
     */

    /**
     * Combines failures: the first one, with later ones added as suppressed.
     * A listener may throw the same Error instance again and again (a static
     * one, or the JVM's preallocated OutOfMemoryError), so this adds at most
     * MAX_SUPPRESSED to any one Error, and never one it already holds:
     * otherwise its suppressed list would grow with every write.
     */
    static Throwable first(Throwable f, Throwable t) {
        if (t == null || t == f)
            return f;
        if (f == null)
            return t;
        Throwable[] held = f.getSuppressed();
        if (held.length < MAX_SUPPRESSED) {
            for (Throwable h : held)
                if (h == t)
                    return f;
            f.addSuppressed(t);
        }
        return f;
    }

    /** Most failures first() adds as suppressed to one Error. */
    static final int MAX_SUPPRESSED = 8;

    /**
     * Calls the listener method matching the event. Logs a RuntimeException;
     * returns an Error (see above), or null.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static Throwable invoke(Registration r, MapEvent<?,?> std) {
        MapEvent e = r.lite ? std.lite() : std;
        MapListener l = r.listener;
        try {
            switch (e.getId()) {
                case MapEvent.ENTRY_INSERTED -> l.entryInserted(e);
                case MapEvent.ENTRY_UPDATED -> l.entryUpdated(e);
                default -> l.entryDeleted(e);
            }
        } catch (RuntimeException ex) {
            LOG.log(System.Logger.Level.WARNING, "MapListener " + l + " failed on " + e, ex);
        } catch (Error err) {
            return err;
        }
        return null;
    }

    /**
     * Tells a mode-D registration that event e was rejected (decision D8).
     * Logs a RuntimeException; returns an Error, or null.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static Throwable reject(Registration r, MapEvent<?,?> std) {
        MapEvent e = r.lite ? std.lite() : std;
        MapListener l = r.listener;
        try {
            l.rejectItem(e);
        } catch (RuntimeException ex) {
            LOG.log(System.Logger.Level.WARNING, "MapListener " + l + " failed in rejectItem for " + e, ex);
        } catch (Error err) {
            return err;
        }
        return null;
    }

    /** Delivers to every registration of the given mode; returns the first Error, or null. */
    static Throwable deliver(Registration[] regs, Delivery mode, MapEvent<?,?> e) {
        Throwable failure = null;
        for (var r : regs)
            if (r.delivery == mode)
                failure = first(failure, invoke(r, e));
        return failure;
    }

    /*
     * Mode B flattening (design §10.5): if a listener writes to a map, the
     * events of that write are appended to this thread's queue and
     * delivered after the current listener returns, never recursively.
     *
     * Cost on the common path (no nesting): one ThreadLocal.get of a
     * per-thread state array that is created once and never removed, and
     * two array stores. The queue is allocated only when a listener writes
     * to a map during a delivery, and dropped when that delivery ends.
     *
     * The state holds only JDK types (an Object[] with the active flag and
     * an ArrayDeque), and OCHM objects only while a delivery runs. A
     * long-lived thread (a container's pooled worker) therefore never pins
     * the class loader that loaded OCHM, so an undeployed application can be
     * collected. (A per-thread object of an OCHM class did pin it.)
     */
    private static final int ACTIVE = 0, QUEUE = 1;

    private static final ThreadLocal<Object[]> STATE = ThreadLocal.withInitial(() -> new Object[2]);

    /**
     * Delivers mode-B events in order; nested deliveries are queued
     * (flattened). Returns the first listener Error, or null: every queued
     * event is still delivered.
     */
    @SuppressWarnings("unchecked")
    static Throwable deliverAfterLock(Registration[] regs, MapEvent<?,?> e1, MapEvent<?,?> e2) {
        var d = STATE.get();
        if (d[ACTIVE] != null) {               // inside a listener: queue, don't nest
            var q = (Queue<Object>) d[QUEUE];  // (Registration[], MapEvent) pairs, flattened
            if (q == null)
                d[QUEUE] = q = new ArrayDeque<>();
            if (e1 != null) { q.add(regs); q.add(e1); }
            if (e2 != null) { q.add(regs); q.add(e2); }
            return null;
        }
        d[ACTIVE] = Boolean.TRUE;
        Throwable failure = null;
        try {
            if (e1 != null) failure = first(failure, deliver(regs, Delivery.SYNC_AFTER_LOCK, e1));
            if (e2 != null) failure = first(failure, deliver(regs, Delivery.SYNC_AFTER_LOCK, e2));
            var q = (Queue<Object>) d[QUEUE];
            if (q != null) {
                for (Object r; (r = q.poll()) != null; )
                    failure = first(failure,
                        deliver((Registration[]) r, Delivery.SYNC_AFTER_LOCK, (MapEvent<?,?>) q.poll()));
            }
            return failure;
        } finally {
            d[ACTIVE] = null;
            d[QUEUE] = null;                   // never keep a grown queue, or its contents
        }
    }
}
