package switchx.research;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Records events as compact strings, e.g. "I k null->1", "D(X) k 1->null"
 * (X = expired), plus the raw events and the delivering thread of each.
 * Not final: tests override a callback to block or write, then call super.
 */
class Recorder<K,V> implements MapListener<K,V> {
    final List<String> events = Collections.synchronizedList(new ArrayList<>());
    final List<MapEvent<K,V>> raw = Collections.synchronizedList(new ArrayList<>());
    final List<String> threads = Collections.synchronizedList(new ArrayList<>());
    volatile int cleared;

    void add(String t, MapEvent<K,V> e) {
        raw.add(e);
        threads.add(Thread.currentThread().getName());
        events.add(t + (e.isExpired() ? "(X)" : "") + " " + e.getKey() + " "
                   + e.getOldValue() + "->" + e.getNewValue());
    }

    @Override public void entryInserted(MapEvent<K,V> e) { add("I", e); }
    @Override public void entryUpdated(MapEvent<K,V> e)  { add("U", e); }
    @Override public void entryDeleted(MapEvent<K,V> e)  { add("D", e); }
    @Override public void entriesCleared(ObservableMap<K,V> m) { cleared++; }

    /** Returns the recorded strings and forgets them. */
    List<String> take() {
        synchronized (events) {
            List<String> r = new ArrayList<>(events);
            events.clear();
            return r;
        }
    }
}
