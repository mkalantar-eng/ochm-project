package switchx.research;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Mode D: delivery on the factory's dispatcher threads (design §7.5, D8). */
class AsyncEventTest {

    static final Duration WAIT = Duration.ofSeconds(10);

    static final class ManualTicker implements Ticker {
        final AtomicLong now = new AtomicLong(1_000_000_000L);
        public long read() { return now.get(); }
        void advance(Duration d) { now.addAndGet(d.toNanos()); }
    }

    /** Records "I k old->new @thread" lines. */
    static class Recorder<K,V> implements MapListener<K,V> {
        final List<String> events = Collections.synchronizedList(new ArrayList<>());
        final List<String> threads = Collections.synchronizedList(new ArrayList<>());
        void add(String t, MapEvent<K,V> e) {
            events.add(t + " " + e.getKey() + " " + e.getOldValue() + "->" + e.getNewValue()
                       + (e.isExpired() ? " expired" : ""));
            threads.add(Thread.currentThread().getName());
        }
        public void entryInserted(MapEvent<K,V> e) { add("I", e); }
        public void entryUpdated(MapEvent<K,V> e)  { add("U", e); }
        public void entryDeleted(MapEvent<K,V> e)  { add("D", e); }
    }

    final ManualTicker ticker = new ManualTicker();
    final List<CacheFactory> opened = new ArrayList<>();

    CacheFactory factory(String name, int threads, int capacity, FactoryConfig.TimekeeperMode mode) {
        CacheFactory f = CacheFactory.create(FactoryConfig.builder().name(name).ticker(ticker)
            .timekeeper(mode).eventThreads(threads).eventQueueCapacity(capacity).build());
        opened.add(f);
        return f;
    }

    CacheFactory manual(String name, int threads, int capacity) {
        return factory(name, threads, capacity, FactoryConfig.TimekeeperMode.MANUAL);
    }

    @AfterEach
    void closeAll() {
        opened.forEach(CacheFactory::close);
    }

    static boolean await(CountDownLatch l) throws InterruptedException {
        return l.await(WAIT.toMillis(), TimeUnit.MILLISECONDS);
    }

    // ---- the queue itself

    @Test
    @Timeout(30)
    void laneKeepsEveryProducersOrderAcrossWrapAndFull() throws Exception {
        EventDispatcher.Lane lane = new EventDispatcher.Lane(64);
        int producers = 4, perProducer = 200_000;
        List<Thread> ts = new ArrayList<>();
        for (int p = 0; p < producers; p++) {
            final long tag = (long) p << 32;
            Thread t = new Thread(() -> {
                for (int i = 0; i < perProducer; i++) {
                    Long item = tag | i;
                    while (!lane.offer(item))
                        Thread.onSpinWait();
                }
            });
            ts.add(t);
            t.start();
        }
        int[] next = new int[producers];
        for (int got = 0; got < producers * perProducer; ) {
            Object o = lane.poll();
            if (o == null) {
                Thread.onSpinWait();
                continue;
            }
            long v = (Long) o;
            int p = (int) (v >>> 32), i = (int) v;
            assertEquals(next[p], i, "producer " + p + " out of order");
            next[p]++;
            got++;
        }
        for (Thread t : ts) t.join();
        assertNull(lane.poll());
        assertTrue(lane.isEmpty());
    }

    @Test
    void capacityIsRoundedUpToAPowerOfTwo() {
        assertEquals(2, new EventDispatcher("x", 1, 1).laneCapacity());
        assertEquals(2, new EventDispatcher("x", 1, 2).laneCapacity());
        assertEquals(4, new EventDispatcher("x", 1, 3).laneCapacity());
        assertEquals(8192, new EventDispatcher("x", 1, 8192).laneCapacity());
        assertEquals(16384, new EventDispatcher("x", 1, 8193).laneCapacity());
    }

    // ---- delivery

    @Test
    void eventsArriveOnADispatcherThreadInWriteOrder() {
        CacheFactory f = manual("order", 2, 1024);
        Cache<String,Integer> c = f.getCache("c");
        Recorder<String,Integer> r = new Recorder<>();
        c.addMapListener(r, false, Delivery.ASYNC);
        c.put("a", 1);
        c.put("a", 2);
        c.merge("a", 5, Integer::sum);
        c.remove("a");
        c.computeIfAbsent("a", k -> 9);
        assertTrue(f.flushEvents(WAIT));
        assertEquals(List.of("I a null->1", "U a 1->2", "U a 2->7", "D a 7->null", "I a null->9"), r.events);
        assertEquals(1, distinct(r.threads).size(), "one key, one thread");
        assertTrue(r.threads.get(0).startsWith("order-events-"), r.threads.get(0));
    }

    /** Distinct elements (synchronized lists are copied under their lock). */
    static <T> Set<T> distinct(java.util.Collection<T> c) {
        synchronized (c) { return new java.util.HashSet<>(c); }
    }

    @Test
    @Timeout(20)
    void writersDoNotWaitForASlowListener() throws Exception {
        CacheFactory f = manual("slow", 1, 1024);
        Cache<Integer,Integer> c = f.getCache("c");
        CountDownLatch release = new CountDownLatch(1);
        Recorder<Integer,Integer> r = new Recorder<>() {
            @Override public void entryInserted(MapEvent<Integer,Integer> e) {
                try { release.await(); } catch (InterruptedException ex) { throw new RuntimeException(ex); }
                super.entryInserted(e);
            }
        };
        c.addMapListener(r, false, Delivery.ASYNC);
        long t0 = System.nanoTime();
        for (int i = 0; i < 100; i++)
            c.put(i, i);
        assertTrue(System.nanoTime() - t0 < TimeUnit.SECONDS.toNanos(5), "writes returned without the listener");
        assertEquals(List.of(), r.events);
        release.countDown();
        assertTrue(f.flushEvents(WAIT));
        assertEquals(100, r.events.size());
    }

    @Test
    @Timeout(20)
    void aFullQueueRejectsTheEventAndReportsItOnTheWriter() throws Exception {
        CacheFactory f = manual("full", 1, 4);
        Cache<String,Integer> c = f.getCache("c");
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        List<String> rejected = Collections.synchronizedList(new ArrayList<>());
        List<String> rejectThreads = Collections.synchronizedList(new ArrayList<>());
        Recorder<String,Integer> r = new Recorder<>() {
            @Override public void entryInserted(MapEvent<String,Integer> e) {
                if (e.getKey().equals("x") && entered.getCount() > 0) {
                    entered.countDown();
                    try { release.await(); } catch (InterruptedException ex) { throw new RuntimeException(ex); }
                }
                super.entryInserted(e);
            }
            @Override public void rejectItem(MapEvent<String,Integer> e) {
                rejected.add((e.getId() == MapEvent.ENTRY_INSERTED ? "I " : "D ") + e.getKey()
                             + (e.isExpired() ? " expired" : ""));
                rejectThreads.add(Thread.currentThread().getName());
            }
        };
        c.addMapListener(r, false, Delivery.ASYNC);
        c.put("x", 1, Duration.ofSeconds(1));
        assertTrue(await(entered));                 // the dispatcher holds x's event; queue empty
        for (int i = 1; i <= 4; i++)
            c.put("k" + i, i);                      // fills the 4 slots
        ticker.advance(Duration.ofSeconds(2));
        c.put("x", 2);                              // expired x reused: two events, one slot -> both rejected
        c.put("k5", 5);                             // rejected
        assertEquals(List.of("D x expired", "I x", "I k5"), rejected);
        assertEquals(Set.of(Thread.currentThread().getName()), distinct(rejectThreads));
        assertEquals(3, c.stats().rejectedEvents());
        release.countDown();
        assertTrue(f.flushEvents(WAIT));
        assertEquals(List.of("I x null->1", "I k1 null->1", "I k2 null->2", "I k3 null->3", "I k4 null->4"),
                     r.events);
        c.put("k6", 6);                             // room again
        assertTrue(f.flushEvents(WAIT));
        assertEquals("I k6 null->6", r.events.get(r.events.size() - 1));
        assertEquals(3, c.stats().rejectedEvents());
    }

    @Test
    void liteAndKeyRegistrations() {
        CacheFactory f = manual("lite", 2, 1024);
        Cache<String,Integer> c = f.getCache("c");
        Recorder<String,Integer> lite = new Recorder<>(), onlyB = new Recorder<>();
        c.addMapListener(lite, true, Delivery.ASYNC);
        c.addKeyListener(onlyB, "b", false, Delivery.ASYNC);
        c.put("a", 1);
        c.put("b", 2);
        c.put("b", 3);
        assertTrue(f.flushEvents(WAIT));
        List<String> l = new ArrayList<>(lite.events);
        Collections.sort(l);                        // different keys: no cross-key order
        assertEquals(List.of("I a null->null", "I b null->null", "U b null->null"), l);
        assertEquals(List.of("I b null->2", "U b 2->3"), onlyB.events);
    }

    @Test
    void configDefaultDeliveryAsyncIsUsedByShortRegistrations() {
        CacheFactory f = manual("dflt", 1, 1024);
        Cache<String,Integer> c = f.getCache("c",
            CacheConfig.<String,Integer>builder().defaultDelivery(Delivery.ASYNC).build());
        Recorder<String,Integer> r = new Recorder<>();
        c.addMapListener(r);
        c.put("a", 1);
        assertTrue(f.flushEvents(WAIT));
        assertEquals(List.of("I a null->1"), r.events);
        assertEquals(List.of("dflt-events-0"), r.threads);
    }

    @Test
    void expiryEventsGoThroughTheDispatcher() {
        CacheFactory f = manual("exp", 2, 1024);
        Cache<String,Integer> c = f.getCache("c",
            CacheConfig.<String,Integer>builder().defaultTtl(Duration.ofSeconds(1)).build());
        Recorder<String,Integer> r = new Recorder<>();
        c.addMapListener(r, false, Delivery.ASYNC);
        c.put("a", 1);
        ticker.advance(Duration.ofSeconds(2));
        f.runTimekeeper();                          // drains on this thread, delivers on a dispatcher
        assertTrue(f.flushEvents(WAIT));
        assertEquals(List.of("I a null->1", "D a 1->null expired"), r.events);
        assertTrue(r.threads.get(1).startsWith("exp-events-"));
    }

    @Test
    void allModesOnOneCacheSeeTheSameEvents() {
        CacheFactory f = manual("mixed", 3, 1 << 14);
        Cache<Integer,Integer> c = f.getCache("c");
        Recorder<Integer,Integer> a = new Recorder<>(), b = new Recorder<>(), d = new Recorder<>();
        c.addMapListener(a, false, Delivery.SYNC_UNDER_LOCK);
        c.addMapListener(b, false, Delivery.SYNC_AFTER_LOCK);
        c.addMapListener(d, false, Delivery.ASYNC);
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (int i = 0; i < 5000; i++) {
            int k = rnd.nextInt(50);
            switch (rnd.nextInt(4)) {
                case 0 -> c.put(k, i);
                case 1 -> c.remove(k);
                case 2 -> c.merge(k, 1, Integer::sum);
                default -> c.putIfAbsent(k, i);
            }
        }
        assertTrue(f.flushEvents(WAIT));
        assertEquals(a.events, b.events);
        // D: per-key order only, so compare the per-key subsequences
        assertEquals(byKey(a.events), byKey(d.events));
        assertEquals(0, c.stats().rejectedEvents());
    }

    static Map<String, List<String>> byKey(List<String> events) {
        Map<String, List<String>> m = new java.util.TreeMap<>();
        synchronized (events) {
            for (String e : events)
                m.computeIfAbsent(e.split(" ")[1], k -> new ArrayList<>()).add(e);
        }
        return m;
    }

    @Test
    @Timeout(20)
    void listenersMayWriteToTheCacheFromTheDispatcher() throws Exception {
        CacheFactory f = manual("nested", 1, 1024);
        Cache<String,Integer> c = f.getCache("c");
        CountDownLatch gotB = new CountDownLatch(1);
        c.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<String,Integer> e) {
                if (e.getKey().equals("a"))
                    c.put("b", e.getNewValue() + 1);   // writes from the dispatcher thread
                else if (e.getKey().equals("b"))
                    gotB.countDown();
            }
        }, false, Delivery.ASYNC);
        c.put("a", 1);
        assertTrue(await(gotB));
        assertEquals(2, c.get("b"));
        assertTrue(f.flushEvents(WAIT));
    }

    @Test
    @Timeout(20)
    void destroyDeliversQueuedEventsBeforeCacheDestroyed() {
        CacheFactory f = manual("destroy", 1, 1024);
        Cache<Integer,Integer> c = f.getCache("c");
        List<String> got = Collections.synchronizedList(new ArrayList<>());
        c.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<Integer,Integer> e) {
                try { Thread.sleep(20); } catch (InterruptedException ex) { throw new RuntimeException(ex); }
                got.add("I " + e.getKey());
            }
            public void cacheDestroyed(ObservableConcurrentHashMap<Integer,Integer> m) { got.add("destroyed"); }
        }, false, Delivery.ASYNC);
        for (int i = 0; i < 5; i++)
            c.put(i, i);
        f.destroyCache("c");
        assertEquals(List.of("I 0", "I 1", "I 2", "I 3", "I 4", "destroyed"), got);
    }

    @Test
    @Timeout(20)
    void destroyCacheNowDiscardsQueuedEventsAndDoesNotWait() throws Exception {
        CacheFactory f = manual("kill", 1, 1024);
        Cache<Integer,Integer> c = f.getCache("c");
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        List<String> got = Collections.synchronizedList(new ArrayList<>());
        c.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<Integer,Integer> e) {
                if (e.getKey() == 0) {
                    entered.countDown();
                    try { release.await(); } catch (InterruptedException ex) { throw new RuntimeException(ex); }
                }
                got.add("I " + e.getKey());
            }
            public void cacheDestroyed(ObservableConcurrentHashMap<Integer,Integer> m) { got.add("destroyed"); }
        }, false, Delivery.ASYNC);
        for (int i = 0; i < 5; i++)
            c.put(i, i);
        assertTrue(await(entered));                 // event 0 running, 1..4 queued
        long t0 = System.nanoTime();
        f.destroyCacheNow("c");                     // must not wait for the blocked listener
        assertTrue(System.nanoTime() - t0 < TimeUnit.SECONDS.toNanos(2));
        assertTrue(c.isDestroyed());
        assertEquals(0, c.mappingCount());
        assertEquals(List.of("destroyed"), got);
        assertFalse(f.cacheNames().contains("c"));
        release.countDown();                        // the running call finishes; the rest is dropped
        assertTrue(f.flushEvents(WAIT));
        assertEquals(List.of("destroyed", "I 0"), got);
        // the name is free again, and a new cache's events flow normally
        Cache<Integer,Integer> c2 = f.getCache("c");
        assertNotSame(c, c2);
        List<String> got2 = Collections.synchronizedList(new ArrayList<>());
        c2.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<Integer,Integer> e) { got2.add("I " + e.getKey()); }
        }, false, Delivery.ASYNC);
        c2.put(7, 7);
        assertTrue(f.flushEvents(WAIT));
        assertEquals(List.of("I 7"), got2);
    }

    @Test
    @Timeout(20)
    void oneSetOfThreadsForManyCachesStoppedByClose() throws Exception {
        CacheFactory f = manual("many", 3, 1024);
        List<Recorder<Integer,Integer>> rs = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            Cache<Integer,Integer> c = f.getCache("c" + i);
            Recorder<Integer,Integer> r = new Recorder<>();
            c.addMapListener(r, false, Delivery.ASYNC);
            rs.add(r);
            for (int k = 0; k < 10; k++)
                c.put(k, k);
        }
        assertTrue(f.flushEvents(WAIT));
        Set<String> seen = new java.util.HashSet<>();
        for (Recorder<Integer,Integer> r : rs) {
            assertEquals(10, r.events.size());
            seen.addAll(distinct(r.threads));
        }
        assertEquals(Set.of("many-events-0", "many-events-1", "many-events-2"), seen);
        List<Thread> threads = Thread.getAllStackTraces().keySet().stream()
            .filter(t -> t.getName().startsWith("many-events-")).toList();
        assertEquals(3, threads.size());
        Cache<Integer,Integer> c0 = f.getCache("c0");
        f.close();
        for (Thread t : threads) {
            t.join(5_000);
            assertFalse(t.isAlive(), t.getName());
        }
        assertThrows(IllegalStateException.class,
                     () -> c0.addMapListener(new Recorder<>(), false, Delivery.ASYNC));
    }

    @Test
    void noDispatcherThreadsUntilTheFirstAsyncRegistration() {
        CacheFactory f = manual("lazy", 2, 1024);
        Cache<Integer,Integer> c = f.getCache("c");
        c.addMapListener(new Recorder<>());         // mode B: no threads
        c.put(1, 1);
        assertTrue(f.flushEvents(WAIT));
        assertTrue(Thread.getAllStackTraces().keySet().stream()
                       .noneMatch(t -> t.getName().startsWith("lazy-events-")));
    }

    /**
     * Writers race with the real timekeeper; a mode-D listener replays
     * every event into a model. Per-key order means every transition must
     * be valid and the model must end equal to the map (empty, once the
     * timekeeper expired everything).
     */
    @Test
    @Timeout(60)
    void racingWritersKeepPerKeyOrderAndReplayExactly() throws Exception {
        CacheFactory f = CacheFactory.create(FactoryConfig.builder().name("drace")
            .eventThreads(3).eventQueueCapacity(1 << 20).build());
        opened.add(f);
        Cache<Integer,Integer> c = f.getCache("c",
            CacheConfig.<Integer,Integer>builder().defaultTtl(Duration.ofMillis(400)).build());
        Map<Integer,Integer> model = new java.util.concurrent.ConcurrentHashMap<>();
        Map<Integer,String> keyThread = new java.util.concurrent.ConcurrentHashMap<>();
        List<String> violations = Collections.synchronizedList(new ArrayList<>());
        java.util.concurrent.atomic.AtomicLong delivered = new java.util.concurrent.atomic.AtomicLong();
        c.addMapListener(new MapListener<Integer,Integer>() {
            void thread(Integer k) {
                delivered.incrementAndGet();
                String me = Thread.currentThread().getName(), prev = keyThread.putIfAbsent(k, me);
                if (prev != null && !prev.equals(me)) violations.add("key " + k + " on " + prev + " and " + me);
            }
            public void entryInserted(MapEvent<Integer,Integer> e) {
                thread(e.getKey());
                if (model.putIfAbsent(e.getKey(), e.getNewValue()) != null) violations.add("ins " + e);
            }
            public void entryUpdated(MapEvent<Integer,Integer> e) {
                thread(e.getKey());
                if (!model.replace(e.getKey(), e.getOldValue(), e.getNewValue())) violations.add("upd " + e);
            }
            public void entryDeleted(MapEvent<Integer,Integer> e) {
                thread(e.getKey());
                if (!model.remove(e.getKey(), e.getOldValue())) violations.add("del " + e);
            }
            public void rejectItem(MapEvent<Integer,Integer> e) { violations.add("rejected " + e); }
        }, false, Delivery.ASYNC);

        int threads = 4, keys = 500;
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        List<Thread> ts = new ArrayList<>();
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
        for (int t = 0; t < threads; t++) {
            Thread th = new Thread(() -> {
                try {
                    ThreadLocalRandom r = ThreadLocalRandom.current();
                    while (System.nanoTime() < end) {
                        int k = r.nextInt(keys), v = r.nextInt(100);
                        switch (r.nextInt(7)) {
                            case 0 -> c.put(k, v);
                            case 1 -> c.put(k, v, Duration.ofMillis(r.nextInt(1, 600)));
                            case 2 -> c.remove(k);
                            case 3 -> c.merge(k, 1, (a, b) -> a % 9 == 0 ? null : a + b);
                            case 4 -> c.computeIfAbsent(k, x -> v);
                            case 5 -> c.replace(k, v);
                            default -> c.get(k);
                        }
                    }
                } catch (Throwable e) {
                    errors.add(e);
                }
            });
            ts.add(th);
            th.start();
        }
        for (Thread th : ts) th.join();
        assertEquals(List.of(), errors);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (c.mappingCount() > 0 && System.nanoTime() < deadline)
            Thread.sleep(50);
        assertEquals(0, c.mappingCount());
        assertTrue(f.flushEvents(WAIT));
        assertEquals(List.of(), violations.subList(0, Math.min(5, violations.size())));
        assertEquals(0, c.stats().rejectedEvents());
        assertEquals(Map.of(), model);
        assertTrue(delivered.get() > 10_000, "delivered " + delivered.get());
        assertTrue(distinct(new ArrayList<>(keyThread.values())).size() > 1, "keys spread over threads");
    }
}
