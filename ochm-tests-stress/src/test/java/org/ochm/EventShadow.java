package org.ochm;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Replays a listener's events into a shadow map and records every event that
 * is impossible at that point (an insert of a present key, an update or delete
 * whose old value is not the shadow's). For a listener mode that keeps per-key
 * order (SYNC_UNDER_LOCK, ASYNC), the shadow equals the map once all writes
 * have stopped and every expired entry was removed.
 *
 * <p>ASYNC delivery may reject an event when its queue is full (by design,
 * decision D8): the event is then reported through rejectItem instead, and
 * that key's stream has a known gap. Such keys are recorded in
 * {@link #gapped}; the checks exclude them (their later events may look
 * impossible), while every other key must replay exactly.
 */
final class EventShadow implements MapListener<Integer, Integer> {

    final String name;
    final boolean ordered;                      // check transitions (per-key order guaranteed)
    final Map<Integer, Integer> shadow = new ConcurrentHashMap<>();
    /**
     * The first impossible transition of each key. One per key is all the
     * checks need, and it stays bounded by the key space: a key with a gap
     * can produce an error on every later event.
     */
    final Map<Integer, String> firstError = new ConcurrentHashMap<>();
    final LongAdder errorCount = new LongAdder();
    final Set<Integer> gapped = ConcurrentHashMap.newKeySet();
    final LongAdder events = new LongAdder(), expired = new LongAdder(), rejected = new LongAdder();

    EventShadow(String name, boolean ordered) {
        this.name = name;
        this.ordered = ordered;
    }

    @Override public void entryInserted(MapEvent<Integer, Integer> e) {
        events.increment();
        if (!ordered) return;
        var prev = shadow.putIfAbsent(e.getKey(), e.getNewValue());
        if (prev != null) error(e.getKey(), "INSERT of present key " + e.getKey() + " (shadow " + prev + ")");
    }

    @Override public void entryUpdated(MapEvent<Integer, Integer> e) {
        events.increment();
        if (!ordered) return;
        if (!shadow.replace(e.getKey(), e.getOldValue(), e.getNewValue()))
            error(e.getKey(), "UPDATE " + e.getKey() + " " + e.getOldValue() + "->" + e.getNewValue()
                  + " but shadow " + shadow.get(e.getKey()));
    }

    @Override public void entryDeleted(MapEvent<Integer, Integer> e) {
        events.increment();
        if (e.isExpired()) expired.increment();
        if (!ordered) return;
        if (!shadow.remove(e.getKey(), e.getOldValue()))
            error(e.getKey(), "DELETE(" + e.getCause() + ") " + e.getKey() + "=" + e.getOldValue()
                  + " but shadow " + shadow.get(e.getKey()));
    }

    @Override public void rejectItem(MapEvent<Integer, Integer> e) {
        if (e.isMapFull())          // a dropped insert (maxSize): no event was lost
            return;
        rejected.increment();
        gapped.add(e.getKey());
    }

    private void error(int key, String s) {
        errorCount.increment();
        firstError.putIfAbsent(key, name + ": " + s);
    }

    /** Transition errors of keys that had no rejected event (at most 20, for the message). */
    List<String> errorsOutsideGaps() {
        var out = new ArrayList<String>();
        for (var e : firstError.entrySet())
            if (!gapped.contains(e.getKey()) && out.size() < 20)
                out.add(e.getValue());
        return out;
    }

    /** m without the keys that had a rejected event. */
    Map<Integer, Integer> outsideGaps(Map<Integer, Integer> m) {
        var r = new HashMap<>(m);
        r.keySet().removeAll(gapped);
        return r;
    }
}
