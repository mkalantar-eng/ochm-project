package switchx.research;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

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
        boolean under = false, after = false, async = false;
        for (Registration r : all) {
            switch (r.delivery) {
                case SYNC_AFTER_LOCK -> after = true;
                case SYNC_UNDER_LOCK -> under = true;
                case ASYNC -> async = true;
            }
        }
        for (Registration[] rs : byKey.values())
            for (Registration r : rs) {
                switch (r.delivery) {
                    case SYNC_AFTER_LOCK -> after = true;
                    case SYNC_UNDER_LOCK -> under = true;
                    case ASYNC -> async = true;
                }
            }
        this.hasLocked = under || async;
        this.hasAfter = after;
        this.hasUnderLock = under;
        this.hasAsync = async;
    }

    /** True if some registration in regs uses the given mode. */
    static boolean any(Registration[] regs, Delivery mode) {
        for (Registration r : regs)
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
        Registration[] k = byKey.get(key);
        if (k == null)
            return all;
        if (all.length == 0)
            return k;
        Registration[] r = Arrays.copyOf(all, all.length + k.length);
        System.arraycopy(k, 0, r, all.length, k.length);
        return r;
    }

    /** Every registration once per listener, for entriesCleared. */
    Registration[] everyone() {
        if (byKey.isEmpty())
            return all;
        java.util.LinkedHashMap<MapListener<?,?>, Registration> m = new java.util.LinkedHashMap<>();
        for (Registration r : all) m.putIfAbsent(r.listener, r);
        for (Registration[] rs : byKey.values())
            for (Registration r : rs) m.putIfAbsent(r.listener, r);
        return m.values().toArray(NONE);
    }

    /** Adds or replaces (same listener, same scope) a registration. */
    ListenerSupport with(Object key, Registration reg) {
        if (key == null)
            return new ListenerSupport(put(all, reg), byKey);
        HashMap<Object, Registration[]> m = new HashMap<>(byKey);
        m.put(key, put(m.getOrDefault(key, NONE), reg));
        return new ListenerSupport(all, Map.copyOf(m));
    }

    /** Removes listener from the given scope (key null: all-entry scope). */
    ListenerSupport without(Object key, MapListener<?,?> listener) {
        if (key == null)
            return new ListenerSupport(remove(all, listener), byKey);
        Registration[] cur = byKey.get(key);
        if (cur == null)
            return this;
        HashMap<Object, Registration[]> m = new HashMap<>(byKey);
        Registration[] next = remove(cur, listener);
        if (next.length == 0) m.remove(key); else m.put(key, next);
        return new ListenerSupport(all, Map.copyOf(m));
    }

    private static Registration[] put(Registration[] a, Registration reg) {
        for (int i = 0; i < a.length; i++)
            if (a[i].listener == reg.listener) {
                Registration[] c = a.clone();
                c[i] = reg;
                return c;
            }
        Registration[] c = Arrays.copyOf(a, a.length + 1);
        c[a.length] = reg;
        return c;
    }

    private static Registration[] remove(Registration[] a, MapListener<?,?> l) {
        for (int i = 0; i < a.length; i++)
            if (a[i].listener == l) {
                Registration[] c = new Registration[a.length - 1];
                System.arraycopy(a, 0, c, 0, i);
                System.arraycopy(a, i + 1, c, i, a.length - i - 1);
                return c;
            }
        return a;
    }

    // ---------------- delivery

    /** Calls the listener method matching the event; logs listener exceptions. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static void invoke(Registration r, MapEvent<?,?> std) {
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
        }
    }

    /** Tells a mode-D registration that event e was rejected (decision D8). */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static void reject(Registration r, MapEvent<?,?> std) {
        MapEvent e = r.lite ? std.lite() : std;
        MapListener l = r.listener;
        try {
            l.rejectItem(e);
        } catch (RuntimeException ex) {
            LOG.log(System.Logger.Level.WARNING, "MapListener " + l + " failed in rejectItem for " + e, ex);
        }
    }

    /** Delivers to every registration of the given mode. */
    static void deliver(Registration[] regs, Delivery mode, MapEvent<?,?> e) {
        for (Registration r : regs)
            if (r.delivery == mode)
                invoke(r, e);
    }

    /*
     * Mode B flattening (design §7.3): if a listener writes to a map, the
     * events of that write are appended to this thread's queue and
     * delivered after the current listener returns, never recursively.
     */
    private static final ThreadLocal<ArrayDeque<Object[]>> PENDING = new ThreadLocal<>();

    /** Delivers mode-B events in order: pairs of (Registration[], MapEvent). */
    static void deliverAfterLock(Registration[] regs, MapEvent<?,?> e1, MapEvent<?,?> e2) {
        ArrayDeque<Object[]> q = PENDING.get();
        if (q != null) {                       // inside a listener: queue, don't nest
            if (e1 != null) q.add(new Object[] {regs, e1});
            if (e2 != null) q.add(new Object[] {regs, e2});
            return;
        }
        q = new ArrayDeque<>();
        PENDING.set(q);
        try {
            if (e1 != null) deliver(regs, Delivery.SYNC_AFTER_LOCK, e1);
            if (e2 != null) deliver(regs, Delivery.SYNC_AFTER_LOCK, e2);
            for (Object[] job; (job = q.poll()) != null; )
                deliver((Registration[]) job[0], Delivery.SYNC_AFTER_LOCK, (MapEvent<?,?>) job[1]);
        } finally {
            PENDING.remove();
        }
    }
}
