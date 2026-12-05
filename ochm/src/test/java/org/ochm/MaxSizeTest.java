package org.ochm;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Maximum size (design §10.9): a full map evicts nothing. A write that would
 * add an entry is dropped silently (ordinary return value, nothing stored)
 * and reported through rejectItem with cause MAP_FULL. Updates, removals and
 * writes over an expired entry of the same key always proceed.
 */
class MaxSizeTest {

    static final Duration NEVER = ExpiringMap.EXPIRY_NEVER;
    final ManualTicker ticker = new ManualTicker();
    final List<CacheFactory> opened = new ArrayList<>();

    @AfterEach
    void closeAll() {
        opened.forEach(CacheFactory::close);
    }

    /** Records every callback, with the thread it ran on. */
    static final class Rec implements MapListener<Object,Object> {
        final ConcurrentLinkedQueue<MapEvent<Object,Object>> inserted = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<MapEvent<Object,Object>> updated = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<MapEvent<Object,Object>> deleted = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<MapEvent<Object,Object>> rejected = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<Thread> rejectThreads = new ConcurrentLinkedQueue<>();
        public void entryInserted(MapEvent<Object,Object> e) { inserted.add(e); }
        public void entryUpdated(MapEvent<Object,Object> e) { updated.add(e); }
        public void entryDeleted(MapEvent<Object,Object> e) { deleted.add(e); }
        public void rejectItem(MapEvent<Object,Object> e) {
            rejected.add(e);
            rejectThreads.add(Thread.currentThread());
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static <K,V> Rec listen(ObservableMap<K,V> m, Delivery d) {
        var r = new Rec();
        m.addMapListener((MapListener) r, false, d);
        return r;
    }

    static ObservableConcurrentHashMap<Integer,Integer> bounded(long max) {
        var m = new ObservableConcurrentHashMap<Integer,Integer>();
        m.setMaxSize(max);
        return m;
    }

    static void assertRejected(Rec r, Object key, Object value) {
        assertEquals(1, r.rejected.size(), "one rejectItem");
        var e = r.rejected.poll();
        assertEquals(MapEvent.ENTRY_INSERTED, e.getId());
        assertEquals(MapEvent.Cause.MAP_FULL, e.getCause());
        assertTrue(e.isMapFull());
        assertFalse(e.isExpired());
        assertFalse(e.isSynthetic());
        assertEquals(key, e.getKey());
        assertNull(e.getOldValue());
        assertEquals(value, e.getNewValue());
        r.rejectThreads.clear();
    }

    // ---- basic rules

    @Test
    void aFullMapDropsNewKeysSilentlyAndReportsThem() {
        var m = bounded(3);
        var r = listen(m, Delivery.SYNC_AFTER_LOCK);
        for (var i = 0; i < 3; i++)
            assertNull(m.put(i, i));
        assertNull(m.put(99, 990), "silent: returns as if absent");
        assertFalse(m.containsKey(99));
        assertNull(m.get(99));
        assertEquals(3, m.size());
        assertEquals(3, r.inserted.size(), "no insert event for the dropped key");
        assertRejected(r, 99, 990);
        assertEquals(1, m.rejectedInsertCount());
        assertEquals(3, m.maxSize());
    }

    @Test
    void updatesRemovalsAndReplacesProceedWhenFull() {
        var m = bounded(2);
        var r = listen(m, Delivery.SYNC_AFTER_LOCK);
        m.put(1, 10);
        m.put(2, 20);
        assertEquals(10, m.put(1, 11), "update of an existing key");
        assertEquals(20, m.putIfAbsent(2, 99), "putIfAbsent of an existing key");
        assertEquals(11, m.replace(1, 12));
        assertTrue(m.replace(1, 12, 13));
        assertEquals(26, m.merge(2, 6, Integer::sum));
        assertEquals(14, m.compute(1, (k, v) -> v + 1));
        assertEquals(15, m.computeIfPresent(1, (k, v) -> v + 1));
        assertEquals(15, m.computeIfAbsent(1, k -> -1), "present: no insert");
        assertEquals(0, r.rejected.size());
        assertEquals(0, m.rejectedInsertCount());
        assertEquals(15, m.remove(1));
        assertNull(m.put(3, 30), "room again after a removal");
        assertEquals(30, m.get(3));
        assertNull(m.put(4, 40));
        assertFalse(m.containsKey(4));
        assertRejected(r, 4, 40);
    }

    @Test
    void everyInsertingOperationIsBounded() {
        var m = bounded(1);
        var r = listen(m, Delivery.SYNC_AFTER_LOCK);
        m.put(0, 0);
        var calls = new AtomicInteger();

        assertNull(m.putIfAbsent(1, 1));
        assertRejected(r, 1, 1);

        assertNull(m.computeIfAbsent(2, k -> { calls.incrementAndGet(); return 2; }));
        assertEquals(0, calls.get(), "a full map does not call the mapping function (no wasted load)");
        assertRejected(r, 2, null);

        assertNull(m.compute(3, (k, v) -> { calls.incrementAndGet(); return 3; }));
        assertEquals(1, calls.get(), "compute must run to know whether it inserts");
        assertRejected(r, 3, 3);

        assertNull(m.compute(4, (k, v) -> null), "computes nothing: not an insert, not rejected");
        assertEquals(0, r.rejected.size());

        assertNull(m.merge(5, 5, Integer::sum));
        assertRejected(r, 5, 5);

        assertNull(m.put(6, 6, Duration.ofMinutes(1)));
        assertRejected(r, 6, 6);
        assertNull(m.putIfAbsent(7, 7, Duration.ofMinutes(1)));
        assertRejected(r, 7, 7);

        var more = new HashMap<Integer,Integer>();
        more.put(0, 100);                       // existing: updated
        more.put(8, 8);                         // new: dropped
        m.putAll(more);
        assertEquals(100, m.get(0));
        assertRejected(r, 8, 8);

        assertEquals(1, m.size());
        assertEquals(7, m.rejectedInsertCount());
        for (var k = 1; k <= 8; k++)
            assertFalse(m.containsKey(k), "key " + k);
    }

    @Test
    void settingTheLimit() {
        var m = bounded(0);
        for (var i = 0; i < 100; i++)
            m.put(i, i);
        assertEquals(100, m.size(), "0: no limit");
        m.setMaxSize(10);                       // below the current size: removes nothing
        assertEquals(100, m.size());
        assertNull(m.put(1000, 1));
        assertFalse(m.containsKey(1000));
        for (var i = 0; i < 91; i++)
            m.remove(i);
        assertEquals(9, m.size());
        m.put(1000, 1);
        assertTrue(m.containsKey(1000), "room once below the limit");
        m.setMaxSize(0);
        m.put(2000, 2);
        assertTrue(m.containsKey(2000), "limit removed");
        assertThrows(IllegalArgumentException.class, () -> m.setMaxSize(-1));
    }

    @Test
    void aLargeLimitSetNearTheCurrentSizeIsExactFromTheFirstInsert() throws Exception {
        // Far below a large limit, inserts trust a sampled size instead of summing the
        // counter. setMaxSize and deserialization must seed that sample, or a map that
        // is already near its new limit would let inserts through unchecked.
        for (var attempt = 0; attempt < 20; attempt++) {
            var m = new ObservableConcurrentHashMap<Integer,Integer>();
            for (var i = 0; i < 100_000; i++)
                m.put(i, i);
            m.setMaxSize(100_010);
            for (var i = 0; i < 1_000; i++)
                m.put(1_000_000 + i, i);
            assertEquals(100_010, m.size(), "setMaxSize near the size");
            m.setMaxSize(0);
            var bytes = new ByteArrayOutputStream();
            m.setMaxSize(100_020);
            try (var out = new ObjectOutputStream(bytes)) {
                out.writeObject(m);
            }
            @SuppressWarnings("unchecked")
            var copy = (ObservableConcurrentHashMap<Integer,Integer>)
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray())).readObject();
            for (var i = 0; i < 1_000; i++)
                copy.put(2_000_000 + i, i);
            assertEquals(100_020, copy.size(), "deserialized near the limit");
        }
    }

    // ---- expiry

    @Test
    void anExpiredEntryNeverBlocksItsOwnKeyAndFreesItsSlotOnceRemoved() {
        var m = new ObservableConcurrentHashMap<Integer,Integer>(16, Duration.ofSeconds(1), ticker);
        m.setMaxSize(100);
        var r = listen(m, Delivery.SYNC_AFTER_LOCK);
        for (var i = 0; i < 100; i++)
            m.put(i, i);
        ticker.advance(Duration.ofSeconds(3));          // all 100 expired, not yet removed
        assertNull(m.put(5, 55), "replacing an expired entry does not grow the map");
        assertEquals(55, m.get(5));
        assertEquals(0, r.rejected.size());
        while (m.expireNow() > 0) { }
        assertEquals(1, m.size());
        for (var i = 1000; i < 1099; i++)
            assertNull(m.put(i, i));
        assertEquals(100, m.size(), "expired entries freed their slots");
        assertEquals(0, r.rejected.size());
        m.put(5000, 1);
        assertRejected(r, 5000, 1);
    }

    @Test
    void writesRejectedWhileFullStillRunMaintenance() {
        // Without other writers or a timekeeper, the only writes are the rejected
        // ones; they must still remove expired entries, or the map stays full forever.
        var m = new ObservableConcurrentHashMap<Integer,Integer>(16, Duration.ofSeconds(1), ticker);
        m.setMaxSize(1_000);
        for (var i = 0; i < 1_000; i++)
            m.put(i, i);
        ticker.advance(Duration.ofSeconds(3));
        var stored = -1;
        for (var w = 0; w < 50 && stored < 0; w++) {
            m.put(10_000 + w, w);
            if (m.containsKey(10_000 + w))
                stored = w;
        }
        assertTrue(stored >= 0, "rejected writes never freed room");
    }

    // ---- bins: chains and trees

    /** Keys that all share one hash: one bin, a chain, then a tree. */
    record Collide(int id) implements Comparable<Collide>, Serializable {
        @Override public int hashCode() { return 42; }
        @Override public int compareTo(Collide o) { return Integer.compare(id, o.id); }
    }

    @Test
    void chainAndTreeBinsAreBoundedToo() {
        for (var max : new int[] {4, 20}) {         // 4: a chain; 20: a tree bin (> TREEIFY_THRESHOLD)
            var m = new ObservableConcurrentHashMap<Collide,Integer>();
            m.setMaxSize(max);
            var r = listen(m, Delivery.SYNC_AFTER_LOCK);
            for (var i = 0; i < max; i++)
                assertNull(m.put(new Collide(i), i));
            assertEquals(max, m.size());
            assertNull(m.put(new Collide(1000), 1), max + ": put");
            assertNull(m.putIfAbsent(new Collide(1001), 1));
            var calls = new AtomicInteger();
            assertNull(m.computeIfAbsent(new Collide(1002), k -> { calls.incrementAndGet(); return 1; }));
            assertEquals(0, calls.get(), max + ": a full map does not call the mapping function");
            assertNull(m.compute(new Collide(1003), (k, v) -> 1));
            assertNull(m.merge(new Collide(1004), 1, Integer::sum));
            assertEquals(5, r.rejected.size(), max + ": five inserts dropped");
            assertEquals(max, m.size());
            assertEquals(0, m.put(new Collide(0), 100), max + ": update in the bin");
            assertEquals(101, m.merge(new Collide(0), 1, Integer::sum));
            assertEquals(102, m.compute(new Collide(0), (k, v) -> v + 1));
            assertEquals(5, r.rejected.size(), max + ": updates are not rejected");
            for (var k = 1000; k <= 1004; k++)
                assertFalse(m.containsKey(new Collide(k)));
        }
    }

    // ---- listeners

    @Test
    void rejectItemGoesToEveryModeOnTheWritingThreadAndToMatchingKeyListenersOnly() throws Exception {
        var f = CacheFactory.create(FactoryConfig.builder().name("max").ticker(ticker)
            .timekeeper(FactoryConfig.TimekeeperMode.MANUAL).build());
        opened.add(f);
        Cache<Integer,Integer> c = f.getCache("c", CacheConfig.<Integer,Integer>builder().maxSize(1).build());
        var a = listen(c, Delivery.SYNC_UNDER_LOCK);
        var b = listen(c, Delivery.SYNC_AFTER_LOCK);
        var d = listen(c, Delivery.ASYNC);
        var lite = new Rec();
        @SuppressWarnings({"unchecked", "rawtypes"}) MapListener<Integer,Integer> liteL = (MapListener) lite;
        c.addMapListener(liteL, true, Delivery.SYNC_AFTER_LOCK);
        var forKey7 = new Rec();
        var forKey8 = new Rec();
        @SuppressWarnings({"unchecked", "rawtypes"}) MapListener<Integer,Integer> k7 = (MapListener) forKey7;
        @SuppressWarnings({"unchecked", "rawtypes"}) MapListener<Integer,Integer> k8 = (MapListener) forKey8;
        c.addKeyListener(k7, 7);
        c.addKeyListener(k8, 8);
        c.put(0, 0);
        c.put(7, 70);                            // full: dropped
        for (var r : List.of(a, b, d, forKey7)) {
            assertEquals(List.of(Thread.currentThread()), List.copyOf(r.rejectThreads),
                         "rejectItem runs on the writer, in every mode");
            assertRejected(r, 7, 70);
        }
        var le = lite.rejected.poll();
        assertNotNull(le);
        assertTrue(le.isMapFull());
        assertEquals(7, le.getKey());
        assertNull(le.getNewValue(), "lite: no values");
        assertEquals(0, forKey8.rejected.size(), "other keys' listeners are not told");
        assertEquals(1, c.rejectedInsertCount());
        assertEquals(1, c.maxSize());
        assertEquals(1, c.config().maxSize());
    }

    @Test
    void aRejectItemListenerMayWriteTheMapAndItsFailuresAreHandledAsForOtherCallbacks() {
        var m = bounded(2);
        m.put(0, 0);
        m.put(1, 1);
        m.addMapListener(new MapListener<>() {
            public void rejectItem(MapEvent<Integer,Integer> e) {
                if (e.getKey() == 10)
                    m.remove(0);                 // outside the bin lock: may write, no deadlock
                if (e.getKey() == 11)
                    throw new IllegalStateException("listener bug");   // logged, write unaffected
                if (e.getKey() == 12)
                    throw new AssertionError("listener Error");        // rethrown to the writer
            }
        }, false, Delivery.SYNC_UNDER_LOCK);
        assertNull(m.put(10, 10));
        assertFalse(m.containsKey(10));
        assertFalse(m.containsKey(0), "the listener freed a slot");
        assertNull(m.put(20, 20));
        assertTrue(m.containsKey(20));
        assertNull(m.put(11, 11), "a RuntimeException in rejectItem is logged");
        assertThrows(AssertionError.class, () -> m.put(12, 12));
        assertFalse(m.containsKey(12));
        assertEquals(3, m.rejectedInsertCount());
    }

    // ---- concurrency

    @Test
    @Timeout(120)
    void concurrentInsertsEachEndInsertedOrRejectedExactlyOnceAndOvershootIsSmall() throws Exception {
        var threads = 16;
        var perThread = 20_000;
        var max = 50_000L;
        for (var round = 0; round < 5; round++) {
            var m = bounded(max);
            var ins = new LongAdder();
            var rej = new LongAdder();
            m.addMapListener(new MapListener<>() {
                public void entryInserted(MapEvent<Integer,Integer> e) { ins.increment(); }
                public void rejectItem(MapEvent<Integer,Integer> e) { rej.increment(); }
            }, false, Delivery.SYNC_AFTER_LOCK);
            var start = new CountDownLatch(1);
            var failure = new AtomicReference<Throwable>();
            var ts = new ArrayList<Thread>();
            for (var t = 0; t < threads; t++) {
                var base = t * 1_000_000;
                ts.add(Thread.ofPlatform().start(() -> {
                    try {
                        start.await();
                        for (var i = 0; i < perThread; i++) {
                            var k = base + i;
                            switch (i % 4) {
                                case 0 -> m.put(k, i);
                                case 1 -> m.putIfAbsent(k, i);
                                case 2 -> m.computeIfAbsent(k, x -> x);
                                default -> m.merge(k, i, Integer::sum);
                            }
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                }));
            }
            start.countDown();
            for (var t : ts) t.join();
            if (failure.get() != null)
                throw new AssertionError(failure.get());
            long attempts = (long) threads * perThread;
            assertEquals(attempts, ins.sum() + rej.sum(), "each insert inserted or rejected, once");
            assertEquals(m.size(), ins.sum(), "insert events match the size");
            assertEquals(rej.sum(), m.rejectedInsertCount());
            assertTrue(m.size() >= max, "filled up: " + m.size());
            assertTrue(m.size() <= max + 16L * threads, "overshoot " + (m.size() - max));
        }
    }

    @Test
    @Timeout(120)
    void aFullTtlCacheKeepsAcceptingAsEntriesExpireAndNeverOvershootsMuch() throws Exception {
        // Real time, a timekeeper thread and the sharded index: writers keep the cache
        // full while entries expire. Every insert of a fresh key must end inserted or
        // rejected exactly once, room must keep coming back, and a sampler must never
        // see the cache much above its limit.
        var threads = 8;
        var max = 20_000L;
        var f = CacheFactory.create(FactoryConfig.builder().name("max-ttl").build());
        opened.add(f);
        Cache<Integer,Integer> c = f.getCache("c", CacheConfig.<Integer,Integer>builder()
            .defaultTtl(Duration.ofMillis(300)).maxSize(max).build());
        var ins = new LongAdder();
        var rej = new LongAdder();
        c.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<Integer,Integer> e) { ins.increment(); }
            public void rejectItem(MapEvent<Integer,Integer> e) { rej.increment(); }
        }, false, Delivery.SYNC_AFTER_LOCK);
        var stop = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        var attempts = new LongAdder();
        var maxSeen = new java.util.concurrent.atomic.AtomicLong();
        var failure = new AtomicReference<Throwable>();
        var ts = new ArrayList<Thread>();
        for (var t = 0; t < threads; t++) {
            var base = t * 100_000_000;
            ts.add(Thread.ofPlatform().start(() -> {
                try {
                    for (var i = 0; System.nanoTime() < stop; i++) {
                        c.put(base + i, i);
                        attempts.increment();
                    }
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            }));
        }
        var sampler = Thread.ofPlatform().start(() -> {
            while (System.nanoTime() < stop)
                maxSeen.accumulateAndGet(c.mappingCount(), Math::max);
        });
        for (var t : ts) t.join();
        sampler.join();
        if (failure.get() != null)
            throw new AssertionError(failure.get());
        assertEquals(attempts.sum(), ins.sum() + rej.sum(), "each insert inserted or rejected, once");
        assertEquals(rej.sum(), c.rejectedInsertCount());
        assertTrue(rej.sum() > 0, "the cache was full at times");
        assertTrue(ins.sum() > 3 * max, "expiry kept freeing room: inserted " + ins.sum());
        // approximate: a few entries per writer (typically 1-6 in total; the sampled
        // sum is not a snapshot either). 16 per writer is 0.6 % of this limit.
        assertTrue(maxSeen.get() <= max + 16L * threads, "size reached " + maxSeen.get());
    }

    // ---- configuration and serialization

    @Test
    void cacheConfigMaxSize() {
        assertEquals(0, CacheConfig.defaults().maxSize());
        var c5 = CacheConfig.<Integer,Integer>builder().maxSize(5).build();
        assertEquals(5, c5.maxSize());
        assertEquals(c5, c5.toBuilder().build());
        assertNotEquals(c5, c5.toBuilder().maxSize(6).build());
        assertTrue(c5.toString().contains("maxSize=5"), c5.toString());
        assertTrue(CacheConfig.defaults().toString().contains("maxSize=none"));
        assertThrows(IllegalArgumentException.class, () -> CacheConfig.builder().maxSize(-1));
    }

    @Test
    void theLimitIsSerializedAndAllEntriesAreRestored() throws Exception {
        var m = bounded(100);
        for (var i = 0; i < 100; i++)
            m.put(i, i);
        m.setMaxSize(50);                        // below the size: entries kept
        var bytes = new ByteArrayOutputStream();
        try (var out = new ObjectOutputStream(bytes)) {
            out.writeObject(m);
        }
        @SuppressWarnings("unchecked")
        var copy = (ObservableConcurrentHashMap<Integer,Integer>)
            new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray())).readObject();
        assertEquals(50, copy.maxSize());
        assertEquals(100, copy.size(), "all entries restored, even above the limit");
        assertNull(copy.put(500, 1));
        assertFalse(copy.containsKey(500));
        assertEquals(1, copy.rejectedInsertCount(), "the counter works after deserialization");
    }

    @Test
    void mapsWithoutALimitAreUnaffected() {
        var m = new ObservableConcurrentHashMap<Integer,Integer>();
        for (var i = 0; i < 10_000; i++)
            m.put(i, i);
        assertEquals(10_000, m.size());
        assertEquals(0, m.maxSize());
        assertEquals(0, m.rejectedInsertCount());
    }

    @Test
    void keySetAddReportsAnInsertDroppedByMaxSizeAsNotAdded() {
        var m = new ObservableConcurrentHashMap<String,Integer>();
        m.setMaxSize(1);
        var keys = m.keySet(0);
        assertTrue(keys.add("a"));
        assertFalse(keys.add("b"), "a dropped key must not be reported as added");
        assertFalse(m.containsKey("b"));
        assertFalse(keys.addAll(List.of("c", "d")), "nothing was added");
        assertFalse(keys.add("a"), "already present");
        assertEquals(3, m.rejectedInsertCount());
        assertFalse(m.entrySet().add(java.util.Map.entry("e", 5)), "entrySet().add of a dropped key");
        assertFalse(m.containsKey("e"));
        assertEquals(4, m.rejectedInsertCount());
        m.remove("a");
        assertTrue(keys.add("b"));
        assertFalse(m.entrySet().add(java.util.Map.entry("f", 6)), "full again");
        m.remove("b");
        assertTrue(m.entrySet().add(java.util.Map.entry("f", 6)));
    }
}
