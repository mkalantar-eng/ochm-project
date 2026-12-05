package org.ochm;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Entries without a TTL are plain JDK-sized nodes; entries with one are
 * TimedNodes. A plain entry that gets a TTL is replaced in its chain by a
 * TimedNode copy under the bin lock. These tests attack that replacement.
 */
class TimedNodeTest {

    static final Duration NEVER = ExpiringMap.EXPIRY_NEVER;
    final ManualTicker ticker = new ManualTicker();

    /** Keys with a chosen hash, so several share one bin (Comparable: tree bins stay fast). */
    record K(String s, int h) implements Comparable<K> {
        @Override public int hashCode() { return h; }
        @Override public int compareTo(K o) { return s.compareTo(o.s); }
    }

    static Class<?> nodeClass(ObservableConcurrentHashMap<?,?> m, Object key) {
        var n = m.findNode(key);
        return n == null ? null : n.getClass();
    }

    @Test
    void untimedEntriesArePlainNodesAndTimedOnesAreTimedNodes() {
        var plain = new ObservableConcurrentHashMap<String,Integer>(16, NEVER, ticker);
        plain.put("a", 1);
        assertEquals(ObservableConcurrentHashMap.Node.class, nodeClass(plain, "a"));
        plain.put("b", 2, Duration.ofMinutes(1));
        assertEquals(ObservableConcurrentHashMap.TimedNode.class, nodeClass(plain, "b"));
        var timed = new ObservableConcurrentHashMap<String,Integer>(16, Duration.ofMinutes(1), ticker);
        timed.put("c", 3);
        assertEquals(ObservableConcurrentHashMap.TimedNode.class, nodeClass(timed, "c"));
        timed.put("d", 4, NEVER);
        assertEquals(ObservableConcurrentHashMap.Node.class, nodeClass(timed, "d"));
    }

    /** Every write that can give a plain entry a TTL, as (map, key) -> write. */
    static final Map<String, BiConsumer<ObservableConcurrentHashMap<K,Integer>, K>> TTL_WRITES = Map.of(
        "setTtl", (m, k) -> assertTrue(m.setTtl(k, Duration.ofSeconds(1))),
        "put(ttl)", (m, k) -> m.put(k, 7, Duration.ofSeconds(1)),
        "replace(ttl)", (m, k) -> assertNotNull(m.replace(k, 7, Duration.ofSeconds(1))),
        "replace(old,new,ttl)", (m, k) -> assertTrue(m.replace(k, m.get(k), 7, Duration.ofSeconds(1))));

    @Test
    void aPlainEntryGetsATimedNodeAtHeadMiddleAndTailOfItsChain() {
        for (var write : TTL_WRITES.entrySet()) {
            for (var pos = 0; pos < 3; pos++) {
                var what = write.getKey() + " at position " + pos;
                var m = new ObservableConcurrentHashMap<K,Integer>(16, NEVER, ticker);
                var expired = new AtomicInteger();
                var events = new AtomicInteger();
                m.addMapListener(new MapListener<>() {
                    public void entryInserted(MapEvent<K,Integer> e) { events.incrementAndGet(); }
                    public void entryUpdated(MapEvent<K,Integer> e) { events.incrementAndGet(); }
                    public void entryDeleted(MapEvent<K,Integer> e) {
                        events.incrementAndGet();
                        if (e.isExpired()) expired.incrementAndGet();
                    }
                }, false, Delivery.SYNC_UNDER_LOCK);
                List<K> keys = List.of(new K("a", 5), new K("b", 5), new K("c", 5));   // one chain: a -> b -> c
                for (var i = 0; i < 3; i++)
                    m.put(keys.get(i), i);
                var k = keys.get(pos);
                events.set(0);
                write.getValue().accept(m, k);
                assertEquals(ObservableConcurrentHashMap.TimedNode.class, nodeClass(m, k), what);
                for (var other : keys)
                    if (other != k)
                        assertEquals(ObservableConcurrentHashMap.Node.class, nodeClass(m, other), what);
                assertEquals(3, m.size(), what + ": the chain kept every entry");
                for (var i = 0; i < 3; i++)
                    if (i != pos)
                        assertEquals(i, m.get(keys.get(i)), what);
                var seen = new HashSet<K>(m.keySet());
                assertEquals(new HashSet<>(keys), seen, what + ": iteration sees each key once");
                assertEquals(write.getKey().equals("setTtl") ? 0 : 1, events.get(), what + ": events");
                ticker.advance(Duration.ofSeconds(3));
                assertEquals(1, m.expireNow(), what + ": the new TimedNode was indexed");
                assertNull(m.get(k), what);
                assertEquals(2, m.size(), what);
                assertEquals(1, expired.get(), what + ": expiry reported once");
            }
        }
    }

    @Test
    void computeFamilyGivesPlainEntriesTimedNodesWithTheDefaultTtl() {
        // compute, computeIfPresent and merge write with the default TTL: on a map whose
        // entries were written with EXPIRY_NEVER, they turn plain nodes into TimedNodes
        for (var op : List.of("compute", "computeIfPresent", "merge")) {
            for (var pos = 0; pos < 3; pos++) {
                var m = new ObservableConcurrentHashMap<K,Integer>(16, Duration.ofSeconds(1), ticker);
                List<K> keys = List.of(new K("a", 5), new K("b", 5), new K("c", 5));
                for (var i = 0; i < 3; i++)
                    m.put(keys.get(i), i, NEVER);           // plain nodes
                var k = keys.get(pos);
                switch (op) {
                    case "compute" -> m.compute(k, (x, v) -> v + 10);
                    case "computeIfPresent" -> m.computeIfPresent(k, (x, v) -> v + 10);
                    default -> m.merge(k, 10, Integer::sum);
                }
                var what = op + " at position " + pos;
                assertEquals(pos + 10, m.get(k), what);
                assertEquals(ObservableConcurrentHashMap.TimedNode.class, nodeClass(m, k), what);
                assertEquals(3, m.size(), what);
                ticker.advance(Duration.ofSeconds(3));
                assertEquals(1, m.expireNow(), what);
                assertEquals(2, m.size(), what);
                for (var i = 0; i < 3; i++)
                    if (i != pos)
                        assertEquals(i, m.get(keys.get(i)), what);
            }
        }
    }

    @Test
    @Timeout(60)
    void readersAndIteratorsNeverMissAnEntryWhileItsNodeIsReplaced() throws Exception {
        // 4,000 keys in chains of 4 (1,000 bins of a 2,048-bin table: no resize, no trees),
        // all present throughout. A writer gives each a TTL (replacing its plain node);
        // readers must always find the value, iterators must see every key exactly once.
        var m = new ObservableConcurrentHashMap<K,Integer>(4096, NEVER, ticker);
        var keys = new ArrayList<K>();
        for (var i = 0; i < 4000; i++) {
            var k = new K("k" + i, i / 4);
            keys.add(k);
            m.put(k, i);
        }
        var stop = new AtomicBoolean();
        Queue<String> errors = new ConcurrentLinkedQueue<>();
        var start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        for (var r = 0; r < 3; r++) {
            threads.add(Thread.ofPlatform().start(() -> {
                try { start.await(); } catch (InterruptedException e) { return; }
                var rnd = ThreadLocalRandom.current();
                while (!stop.get()) {
                    var i = rnd.nextInt(4000);
                    var v = m.get(keys.get(i));
                    if (v == null || v != i)
                        errors.add("get " + keys.get(i) + " = " + v);
                }
            }));
        }
        for (var r = 0; r < 2; r++) {
            threads.add(Thread.ofPlatform().start(() -> {
                try { start.await(); } catch (InterruptedException e) { return; }
                while (!stop.get()) {
                    var count = new HashMap<K,Integer>();
                    for (var k : m.keySet())
                        count.merge(k, 1, Integer::sum);
                    for (var k : keys)
                        if (count.getOrDefault(k, 0) != 1)
                            errors.add("iteration saw " + k + " " + count.getOrDefault(k, 0) + " times");
                }
            }));
        }
        start.countDown();
        for (var round = 0; round < 20; round++)      // repeatedly: plain again, then timed
            for (var k : keys) {
                if (round % 2 == 0)
                    assertTrue(m.setTtl(k, Duration.ofHours(1)));
                else
                    m.put(k, m.get(k), NEVER);         // keeps the TimedNode (deadline 0)
            }
        stop.set(true);
        for (var t : threads) t.join();
        assertEquals(List.of(), List.copyOf(errors).subList(0, Math.min(5, errors.size())));
        assertEquals(4000, m.size());
    }

    @Test
    void resizeAndTreeBinsKeepTimedAndPlainNodesApart() throws Exception {
        var m = new ObservableConcurrentHashMap<K,Integer>(16, NEVER, ticker);
        // random hashes: bins hold several nodes, so resizes copy nodes (not only reuse them)
        var rnd = new java.util.Random(42);
        var h = new int[2000];
        for (var i = 0; i < h.length; i++)
            h[i] = rnd.nextInt() & 0x7fffffff;
        for (var i = 0; i < 2000; i++)                 // grows from 16 bins: many transfers (distinct hashes: no tree bins)
            m.put(new K("r" + i, h[i]), i, (i % 2 == 0) ? Duration.ofSeconds(1) : NEVER);
        for (var i = 0; i < 40; i++)                   // 40 keys in one bin: a tree bin
            m.put(new K("t" + i, 77_777), i, (i % 2 == 0) ? Duration.ofSeconds(1) : NEVER);
        for (var i = 0; i < 2000; i++) {
            var c = nodeClass(m, new K("r" + i, h[i]));
            if (i % 2 == 0) assertEquals(ObservableConcurrentHashMap.TimedNode.class, c, "r" + i);
            else assertEquals(ObservableConcurrentHashMap.Node.class, c, "r" + i);
        }
        assertEquals(ObservableConcurrentHashMap.TreeNode.class, nodeClass(m, new K("t1", 77_777)));
        for (var i = 0; i < 36; i++)                   // shrink the tree back to a list (untreeify)
            m.remove(new K("t" + (i + 4), 77_777));
        for (var i = 0; i < 4; i++) {
            var c = nodeClass(m, new K("t" + i, 77_777));
            assertTrue(c == ObservableConcurrentHashMap.TimedNode.class || c == ObservableConcurrentHashMap.Node.class
                       || c == ObservableConcurrentHashMap.TreeNode.class, "t" + i + ": " + c);
            if (i % 2 == 0) assertNotEquals(ObservableConcurrentHashMap.Node.class, c, "t" + i + " lost its deadline");
        }
        ticker.advance(Duration.ofSeconds(3));
        while (m.expireNow() > 0) { }
        assertEquals(1000 + 2, m.size(), "every timed entry expired, every plain one stayed");
        for (var i = 1; i < 2000; i += 2)
            assertEquals(i, m.get(new K("r" + i, h[i])));
    }

    @Test
    void serializationKeepsPlainAndTimedEntriesApart() throws Exception {
        var m = new ObservableConcurrentHashMap<String,Integer>(16, NEVER, ticker);
        m.put("plain", 1);
        m.put("timed", 2, Duration.ofHours(1));
        var bytes = new ByteArrayOutputStream();
        try (var out = new ObjectOutputStream(bytes)) { out.writeObject(m); }
        @SuppressWarnings("unchecked")
        var copy = (ObservableConcurrentHashMap<String,Integer>)
            new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray())).readObject();
        assertEquals(ObservableConcurrentHashMap.Node.class, nodeClass(copy, "plain"));
        assertEquals(ObservableConcurrentHashMap.TimedNode.class, nodeClass(copy, "timed"));
        assertEquals(Map.of("plain", 1, "timed", 2), new HashMap<>(copy));
    }

    @Test
    @Timeout(120)
    void underLockEventsKeepPerKeyOrderWhileHeadNodesAreReplaced() throws Exception {
        // 8 threads write 6 keys of one bin (so heads are replaced often) with a mix of
        // TTL and no-TTL writes; an under-lock listener replays every event into a shadow
        // that must accept each transition and equal the map at the end.
        var m = new ObservableConcurrentHashMap<K,Integer>(16, NEVER, ticker);
        Map<K,Integer> shadow = new ConcurrentHashMap<>();
        Queue<String> bad = new ConcurrentLinkedQueue<>();
        m.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<K,Integer> e) {
                if (shadow.putIfAbsent(e.getKey(), e.getNewValue()) != null) bad.add("insert " + e);
            }
            public void entryUpdated(MapEvent<K,Integer> e) {
                if (!shadow.replace(e.getKey(), e.getOldValue(), e.getNewValue())) bad.add("update " + e);
            }
            public void entryDeleted(MapEvent<K,Integer> e) {
                if (!shadow.remove(e.getKey(), e.getOldValue())) bad.add("delete " + e);
            }
        }, false, Delivery.SYNC_UNDER_LOCK);
        var keys = new K[6];
        for (var i = 0; i < 6; i++) keys[i] = new K("h" + i, 9);
        var threads = new ArrayList<Thread>();
        var seq = new AtomicInteger();
        for (var t = 0; t < 8; t++) {
            threads.add(Thread.ofPlatform().start(() -> {
                var rnd = ThreadLocalRandom.current();
                for (var n = 0; n < 200_000; n++) {
                    var k = keys[rnd.nextInt(6)];
                    var v = seq.incrementAndGet();
                    switch (rnd.nextInt(8)) {
                        case 0 -> m.put(k, v);
                        case 1 -> m.put(k, v, Duration.ofHours(1));
                        case 2 -> m.setTtl(k, Duration.ofHours(1));
                        case 3 -> m.put(k, v, NEVER);
                        case 4 -> m.remove(k);
                        case 5 -> m.compute(k, (x, old) -> old == null ? v : null);
                        case 6 -> m.merge(k, v, (a, b) -> b);
                        default -> m.replace(k, v, Duration.ofMinutes(5));
                    }
                }
            }));
        }
        for (var t : threads) t.join();
        assertEquals(List.of(), List.copyOf(bad).subList(0, Math.min(5, bad.size())));
        assertEquals(new HashMap<>(m), new HashMap<>(shadow));
    }

    @Test
    void underLockListenerReadsTheNewValueWhenAPlainHeadBecomesTimed() {
        // the head of its bin is a plain node; giving it a TTL replaces it by a
        // TimedNode copy, and the under-lock listener must see the new value,
        // as for every other write
        var m = new ObservableConcurrentHashMap<String,Integer>(16, NEVER, ticker);
        m.put("a", 1);
        assertEquals(ObservableConcurrentHashMap.Node.class, nodeClass(m, "a"));
        var seen = new AtomicInteger();
        m.addMapListener(new MapListener<String,Integer>() {
            public void entryUpdated(MapEvent<String,Integer> e) {
                seen.set(m.get("a"));
            }
        }, false, Delivery.SYNC_UNDER_LOCK);
        m.put("a", 2, Duration.ofMinutes(1));
        assertEquals(2, seen.get(), "under-lock listener read the old value");
        assertEquals(ObservableConcurrentHashMap.TimedNode.class, nodeClass(m, "a"));
        assertEquals(2, m.get("a"));
    }
}
