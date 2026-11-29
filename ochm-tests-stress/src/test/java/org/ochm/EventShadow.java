package org.ochm;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.LongAdder;

/**
 * Replays a listener's events into a shadow map and records every event that
 * is impossible at that point (an insert of a present key, an update or delete
 * whose old value is not the shadow's). For a listener mode that keeps per-key
 * order (SYNC_UNDER_LOCK, ASYNC), the shadow equals the map once all writes
 * have stopped and every expired entry was removed.
 */
final class EventShadow implements MapListener<Integer, Integer> {

    final String name;
    final boolean ordered;                      // check transitions (per-key order guaranteed)
    final Map<Integer, Integer> shadow = new ConcurrentHashMap<>();
    final Queue<String> errors = new ConcurrentLinkedQueue<>();
    final LongAdder events = new LongAdder(), expired = new LongAdder(), rejected = new LongAdder();

    EventShadow(String name, boolean ordered) {
        this.name = name;
        this.ordered = ordered;
    }

    @Override public void entryInserted(MapEvent<Integer, Integer> e) {
        events.increment();
        if (!ordered) return;
        var prev = shadow.putIfAbsent(e.getKey(), e.getNewValue());
        if (prev != null) error("INSERT of present key " + e.getKey() + " (shadow " + prev + ")");
    }

    @Override public void entryUpdated(MapEvent<Integer, Integer> e) {
        events.increment();
        if (!ordered) return;
        if (!shadow.replace(e.getKey(), e.getOldValue(), e.getNewValue()))
            error("UPDATE " + e.getKey() + " " + e.getOldValue() + "->" + e.getNewValue()
                  + " but shadow " + shadow.get(e.getKey()));
    }

    @Override public void entryDeleted(MapEvent<Integer, Integer> e) {
        events.increment();
        if (e.isExpired()) expired.increment();
        if (!ordered) return;
        if (!shadow.remove(e.getKey(), e.getOldValue()))
            error("DELETE(" + e.getCause() + ") " + e.getKey() + "=" + e.getOldValue()
                  + " but shadow " + shadow.get(e.getKey()));
    }

    @Override public void rejectItem(MapEvent<Integer, Integer> e) {
        rejected.increment();
    }

    private void error(String s) {
        if (errors.size() < 20) errors.add(name + ": " + s);
    }
}
