package org.ochm;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class ExpiryTest {

    /** One expiry tick: 2^28 ns, about 268 ms. */
    static final long TICK = 1L << 28;
    static final Duration NEVER = ExpiringMap.EXPIRY_NEVER;

    final ManualTicker ticker = new ManualTicker();

    ObservableConcurrentHashMap<String,String> map(Duration defaultTtl) {
        return new ObservableConcurrentHashMap<>(16, defaultTtl, ticker);
    }

    // ---- basics and rounding

    @Test
    void mapWithoutTtlsNeverCreatesAnIndex() {
        var m = new ObservableConcurrentHashMap<String,String>();
        m.put("a", "1");
        m.computeIfAbsent("b", k -> "2");
        m.merge("a", "x", String::concat);
        assertEquals(Map.of("a", "1x", "b", "2"), Map.copyOf(m));
        assertEquals(new ExpiryStats(0, 0, 0), m.expiryStats());
        assertEquals(Long.MAX_VALUE, m.nextExpiryDelay(TimeUnit.NANOSECONDS));
        assertEquals(0, m.expireNow());
        assertEquals(NEVER, m.getTtl("a"));
    }

    /**
     * Timed writes without listeners share one WriteOp per thread stripe while
     * tick, deadline and KEEP_TTL match (sharedOp). Writes in one tick that
     * differ in any of them must not get each other's deadline, and a listener
     * registered later must still see every write.
     */
    @Test
    void writesInOneTickWithDifferentTtlsKeepTheirOwnDeadlines() {
        var m = map(Duration.ofMinutes(5));
        for (int round = 0; round < 3; round++) {       // the shared op is reused across rounds
            m.put("a" + round, "v", Duration.ofHours(1));
            m.put("b" + round, "v", Duration.ofMinutes(10));
            m.put("c" + round, "v");                     // default TTL
            m.put("a" + round, "w", ExpiringMap.KEEP_TTL);
            m.put("b" + round, "w");                     // default TTL replaces the 10 min
            m.put("d" + round, "v", Duration.ofHours(1));
        }
        for (int round = 0; round < 3; round++) {
            assertTtl(Duration.ofHours(1), m.getTtl("a" + round));
            assertTtl(Duration.ofMinutes(5), m.getTtl("b" + round));
            assertTtl(Duration.ofMinutes(5), m.getTtl("c" + round));
            assertTtl(Duration.ofHours(1), m.getTtl("d" + round));
        }
        var events = new ArrayList<String>();
        m.addMapListener(new MapListener<>() {
            @Override public void entryInserted(MapEvent<String,String> e) { events.add("I " + e.getKey()); }
            @Override public void entryUpdated(MapEvent<String,String> e) { events.add("U " + e.getKey()); }
            @Override public void entryDeleted(MapEvent<String,String> e) { events.add("D " + e.getKey()); }
        });
        m.put("e", "v", Duration.ofHours(1));
        m.put("a0", "x", ExpiringMap.KEEP_TTL);
        assertEquals(List.of("I e", "U a0"), events);
        assertTtl(Duration.ofHours(1), m.getTtl("a0"));
        ticker.advance(Duration.ofMinutes(6));          // the 5 min entries expire, the 1 h ones stay
        assertNull(m.get("b0"));
        assertNull(m.get("c2"));
        assertEquals("x", m.get("a0"));
        assertEquals("v", m.get("d1"));
    }

    /** A TTL as reported, which is rounded up to the next tick: within one tick of expected. */
    static void assertTtl(Duration expected, Duration actual) {
        long diff = actual.toNanos() - expected.toNanos();
        assertTrue(diff >= 0 && diff <= TICK, () -> "expected about " + expected + ", got " + actual);
    }

    @Test
    void entryIsNeverHiddenBeforeItsTtlAndAtMostOneTickAfter() {
        var m = map(NEVER);
        m.put("k", "v", Duration.ofMillis(100));
        ticker.advance(Duration.ofMillis(99));
        assertEquals("v", m.get("k"));
        // rounded up to the next tick boundary: still visible just before it
        ticker.advance(TICK - Duration.ofMillis(99).toNanos() - 1);
        assertEquals("v", m.get("k"));
        ticker.advance(TICK);
        assertNull(m.get("k"));
        assertFalse(m.containsKey("k"));
        assertEquals("d", m.getOrDefault("k", "d"));
    }

    @Test
    void defaultTtlAppliesAndPlainPutResetsIt() {
        var m = map(Duration.ofSeconds(1));
        m.put("k", "v1");
        ticker.advance(Duration.ofMillis(800));
        m.put("k", "v2");                        // D1: reset to the default
        ticker.advance(Duration.ofMillis(800));
        assertEquals("v2", m.get("k"));
        ticker.advance(Duration.ofSeconds(1));
        assertNull(m.get("k"));
    }

    @Test
    void keepTtlKeepsTheExistingDeadline() {
        var m = map(Duration.ofSeconds(10));
        m.put("k", "v1", Duration.ofSeconds(1));
        ticker.advance(Duration.ofMillis(500));
        assertEquals("v1", m.put("k", "v2", ExpiringMap.KEEP_TTL));
        ticker.advance(Duration.ofSeconds(1));
        assertNull(m.get("k"));
        // a new entry with KEEP_TTL gets the default
        m.put("n", "v", ExpiringMap.KEEP_TTL);
        ticker.advance(Duration.ofSeconds(5));
        assertEquals("v", m.get("n"));
    }

    @Test
    void neverExpiringEntriesInAMapWithADefaultTtl() {
        var m = map(Duration.ofSeconds(1));
        m.put("forever", "v", NEVER);
        m.put("short", "v");
        ticker.advance(Duration.ofDays(400));
        assertEquals("v", m.get("forever"));
        assertNull(m.get("short"));
        assertEquals(NEVER, m.getTtl("forever"));
        m.expireNow();
        assertEquals(1, m.size());
    }

    @Test
    void hugeTtlSaturatesToNever() {
        var m = map(NEVER);
        m.put("k", "v", Duration.ofDays(365L * 100));
        assertEquals(NEVER, m.getTtl("k"));
    }

    @Test
    void constructorRejectsBadDefaults() {
        assertThrows(IllegalArgumentException.class, () -> map(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> map(Duration.ofSeconds(-1)));
        assertThrows(IllegalArgumentException.class, () -> map(ExpiringMap.KEEP_TTL));
        assertThrows(NullPointerException.class, () -> map(null));
    }

    // ---- already-past TTL (design §7.2)

    @Test
    void zeroTtlRemovesAndNeverInserts() {
        var m = map(NEVER);
        assertNull(m.put("a", "v", Duration.ZERO));
        assertFalse(m.containsKey("a"));
        m.put("a", "old");
        assertEquals("old", m.put("a", "new", Duration.ofSeconds(-5)));
        assertFalse(m.containsKey("a"));
        assertEquals(0, m.size());
        m.put("b", "old");
        assertEquals("old", m.putIfAbsent("b", "new", Duration.ZERO));  // present: unchanged
        assertEquals("old", m.get("b"));
        assertNull(m.putIfAbsent("c", "new", Duration.ZERO));
        assertFalse(m.containsKey("c"));
        assertFalse(m.replace("b", "nope", "x", Duration.ZERO));
        assertTrue(m.replace("b", "old", "x", Duration.ZERO));
        assertFalse(m.containsKey("b"));
        assertEquals(2, m.expiryStats().expiredCount());
    }

    // ---- writes that meet an expired entry treat it as absent (design §7.1)

    @Test
    void writesTreatExpiredEntriesAsAbsent() {
        var m = map(Duration.ofSeconds(1));
        for (var k : List.of("put", "pia", "rep", "rem", "remkv", "cia", "cip", "cmp", "mrg"))
            m.put(k, "old");
        ticker.advance(Duration.ofSeconds(2));

        assertNull(m.put("put", "new"));
        assertEquals("new", m.get("put"));
        assertNull(m.putIfAbsent("pia", "new"));
        assertEquals("new", m.get("pia"));
        assertNull(m.replace("rep", "new"));
        assertFalse(m.containsKey("rep"));
        assertNull(m.remove("rem"));
        assertFalse(m.remove("remkv", "old"));
        assertEquals("new", m.computeIfAbsent("cia", k -> "new"));
        assertNull(m.computeIfPresent("cip", (k, v) -> fail("must not be called")));
        assertEquals("seen:null", m.compute("cmp", (k, v) -> "seen:" + v));
        assertEquals("new", m.merge("mrg", "new", (a, b) -> fail("must not be called")));

        // put, pia, cia, cmp, mrg present again
        assertEquals(5, m.size());
        assertEquals(9, m.expiryStats().expiredCount());
    }

    @Test
    void updateOfLiveEntryDoesNotCountAsExpiry() {
        var m = map(Duration.ofSeconds(1));
        m.put("k", "v");
        assertEquals("v", m.put("k", "w"));
        assertEquals("w", m.replace("k", "x"));
        assertEquals("x", m.computeIfAbsent("k", k -> "y"));
        assertEquals("xz", m.merge("k", "z", String::concat));
        assertEquals(0, m.expiryStats().expiredCount());
    }

    // ---- traversals hide expired entries

    @Test
    void viewsAndBulkOperationsSkipExpiredEntries() {
        var m = map(NEVER);
        for (var i = 0; i < 100; i++)
            m.put("k" + i, "v" + i, (i % 2 == 0) ? Duration.ofSeconds(1) : NEVER);
        ticker.advance(Duration.ofSeconds(2));

        Set<String> expected = new HashSet<>();
        for (var i = 1; i < 100; i += 2)
            expected.add("k" + i);
        assertEquals(expected, new HashSet<>(m.keySet()));
        assertEquals(50, countIter(m.values().iterator()));
        assertEquals(50, countIter(m.entrySet().iterator()));
        assertEquals(50, m.keySet().stream().count());
        assertEquals(50, m.keySet().parallelStream().count());
        assertEquals(50, m.reduceValuesToLong(1, v -> 1L, 0L, Long::sum));
        assertEquals(50, m.reduceValuesToLong(Long.MAX_VALUE, v -> 1L, 0L, Long::sum));   // sequential
        assertFalse(m.containsValue("v0"));
        assertTrue(m.containsValue("v1"));
        assertFalse(m.toString().contains("k0="));
        int[] n = {0};
        m.forEach((k, v) -> n[0]++);
        assertEquals(50, n[0]);
        m.forEach(1, (k, v) -> { assertTrue(expected.contains(k)); });
    }

    static int countIter(java.util.Iterator<?> it) {
        var n = 0;
        while (it.hasNext()) { it.next(); n++; }
        return n;
    }

    // ---- maintenance

    @Test
    void sizeHandsDueEntriesOffAndTheNextWriteRemovesThem() {
        var m = map(Duration.ofSeconds(1));
        for (var i = 0; i < 1000; i++)
            m.put("k" + i, "v");
        assertEquals(1000, m.size());
        ticker.advance(Duration.ofSeconds(2));
        // size() is a read: lock-free maintenance only (it may run inside a
        // compute function), so the due entries are handed off, not removed
        assertEquals(1000, m.size());
        assertEquals(0, m.expiryStats().expiredCount());
        m.put("other", "v");                  // a write removes what was handed off
        assertEquals(1, m.size());
        assertEquals(1000, m.expiryStats().expiredCount());
    }

    /** Keys whose hash is chosen, to put them in known bins. */
    record BinKey(String s, int h) {
        @Override public int hashCode() { return h; }
    }

    @Test
    @Timeout(30)
    void readsInsideComputeFunctionsNeverDeadlock() throws Exception {
        // Two compute functions, on two bins, each read the map (allowed by the
        // ConcurrentHashMap contract) and hit an expired entry. Reads used to run
        // full maintenance, which removes entries in other bins under their locks:
        // each thread then waited for the bin the other one held.
        var m = new ObservableConcurrentHashMap<BinKey,Integer>(1024, Duration.ofSeconds(1), ticker);
        for (var i = 0; i < 400; i++)
            m.put(new BinKey("e" + i, 1 + (i & 1)), i);   // due soon, in bins 1 and 2
        m.put(new BinKey("r1", 3), 0);
        m.put(new BinKey("r2", 4), 0);
        ticker.advance(Duration.ofSeconds(3));
        var held = new CountDownLatch(2);
        var go = new CountDownLatch(1);
        var threads = new ArrayList<Thread>();
        for (var j = 1; j <= 2; j++) {
            var bin = j;
            threads.add(Thread.ofPlatform().start(() -> m.compute(new BinKey("x" + bin, bin), (k, v) -> {
                held.countDown();
                try {
                    go.await();
                    if (bin == 2)
                        Thread.sleep(100);              // thread 1 starts the maintenance
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                assertNull(m.get(new BinKey("r" + bin, 2 + bin)));   // an expired hit
                return 1;
            })));
        }
        held.await();
        go.countDown();
        for (var t : threads) {
            t.join(10_000);
            assertFalse(t.isAlive(), t + " deadlocked");
        }
        m.expireNow();
        assertEquals(402, m.expiryStats().expiredCount());
    }

    @Test
    @Timeout(30)
    void nextExpiryDelayInsideAComputeFunctionDoesNotWaitForTheDrainer() throws Exception {
        // The drainer (here expireNow; in a factory, the timekeeper) waits for the
        // bin lock a compute function holds; nextExpiryDelay inside that function
        // used to wait for the drainer.
        var m = new ObservableConcurrentHashMap<BinKey,Integer>(16, Duration.ofSeconds(1), ticker);
        m.put(new BinKey("y", 42), 1);
        ticker.advance(Duration.ofSeconds(3));
        var inCompute = new CountDownLatch(1);
        var go = new CountDownLatch(1);
        var delay = new AtomicLong(-1);
        var computing = Thread.ofPlatform().start(() -> m.compute(new BinKey("x", 42), (k, v) -> {
            inCompute.countDown();
            try {
                go.await();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            delay.set(m.nextExpiryDelay(TimeUnit.MILLISECONDS));
            return 1;
        }));
        inCompute.await();
        var drainer = Thread.ofPlatform().start(m::expireNow);
        while (drainer.getState() != Thread.State.BLOCKED)    // waits for the compute's bin
            Thread.sleep(1);
        go.countDown();
        computing.join(10_000);
        assertFalse(computing.isAlive(), "nextExpiryDelay waited for the drainer");
        assertEquals(0, delay.get(), "a drain is running: something may be due now");
        drainer.join(10_000);
        assertEquals(1, m.expiryStats().expiredCount());
    }

    @Test
    void expireNowRespectsItsBudgetAndResumes() {
        var m = map(Duration.ofSeconds(1));
        for (var i = 0; i < 100; i++)
            m.put("k" + i, "v");
        ticker.advance(Duration.ofSeconds(2));
        assertEquals(10, m.expireNow(10));
        assertEquals(90, m.mappingCountNoDrain());
        int total = 10, r;
        while ((r = m.expireNow(7)) > 0)
            total += r;
        assertEquals(100, total);
        assertEquals(0, m.mappingCountNoDrain());
        assertTrue(m.expiryStats().drainBudgetExhausted() > 0);
    }

    @Test
    void writesDrainOnceATickHasPassed() {
        var m = map(Duration.ofSeconds(1));
        for (var i = 0; i < 500; i++)
            m.put("k" + i, "v");
        ticker.advance(Duration.ofSeconds(2));
        m.put("trigger", "v");                // passes the tick gate and drains
        assertEquals(1, m.mappingCountNoDrain());
    }

    @Test
    void extendedDeadlinesAreRefiledNotExpired() {
        var m = map(Duration.ofSeconds(1));
        m.put("k", "v");
        for (var i = 0; i < 20; i++) {          // keep rewriting: always fresh
            ticker.advance(Duration.ofMillis(500));
            m.put("k", "v" + i);
            assertEquals(0, m.expireNow());
        }
        assertEquals("v19", m.get("k"));
        ticker.advance(Duration.ofSeconds(2));
        assertEquals(1, m.expireNow());
        assertEquals(0, m.mappingCountNoDrain());
    }

    @Test
    void shortenedTtlHidesOnTimeAndIsRemovedByTheDrain() {
        var m = map(NEVER);
        m.put("k", "v", Duration.ofMinutes(10));
        m.expireNow();          // moves the node into its 10-minute wheel slot
        assertTrue(m.setTtl("k", Duration.ofSeconds(1)));
        ticker.advance(Duration.ofSeconds(2));
        assertNull(m.get("k"));                   // hidden on time
        assertEquals(0, m.expireNow());           // removal waits for the old slot (design §8.4)
        ticker.advance(Duration.ofMinutes(11));
        assertEquals(1, m.expireNow());
        assertEquals(0, m.mappingCountNoDrain());
    }

    @Test
    void ttlsBeyondOneWheelRevolution() {
        var m = map(NEVER);
        m.put("k", "v", Duration.ofHours(1));   // ~13 revolutions of ~18 min
        for (var i = 0; i < 59; i++) {
            ticker.advance(Duration.ofMinutes(1));
            assertEquals(0, m.expireNow());
        }
        assertEquals("v", m.get("k"));
        ticker.advance(Duration.ofMinutes(2));
        assertNull(m.get("k"));                   // an expired hit hands it off (design §9.1)
        m.expireNow();
        assertEquals(1, m.expiryStats().expiredCount());
        assertEquals(0, m.mappingCountNoDrain());
    }

    @Test
    void longIdleGapsDrainEverySlotOnce() {
        var m = map(NEVER);
        for (var i = 0; i < 2000; i++)
            m.put("k" + i, "v", Duration.ofSeconds(1 + i));
        ticker.advance(Duration.ofDays(3));
        assertEquals(2000, m.expireNow());
    }

    @Test
    void setTtlAndGetTtl() {
        var m = map(NEVER);
        assertFalse(m.setTtl("missing", Duration.ofSeconds(1)));
        assertNull(m.getTtl("missing"));
        m.put("k", "v");
        assertEquals(NEVER, m.getTtl("k"));
        assertTrue(m.setTtl("k", Duration.ofSeconds(10)));
        var ttl = m.getTtl("k");
        assertTrue(ttl.compareTo(Duration.ofSeconds(10)) >= 0, ttl.toString());
        assertTrue(ttl.compareTo(Duration.ofSeconds(10).plusNanos(TICK)) <= 0, ttl.toString());
        assertTrue(m.setTtl("k", NEVER));
        ticker.advance(Duration.ofDays(1));
        assertEquals("v", m.get("k"));
        assertTrue(m.setTtl("k", Duration.ZERO));
        assertFalse(m.containsKey("k"));
        assertEquals(1, m.expiryStats().expiredCount());
    }

    @Test
    void nextExpiryDelay() {
        var m = map(NEVER);
        m.put("never", "v");
        assertEquals(Long.MAX_VALUE, m.nextExpiryDelay(TimeUnit.NANOSECONDS));
        m.put("k", "v", Duration.ofSeconds(5));
        var d = m.nextExpiryDelay(TimeUnit.NANOSECONDS);
        assertTrue(d >= Duration.ofSeconds(5).toNanos(), "never early: " + d);
        assertTrue(d <= Duration.ofSeconds(5).toNanos() + 2 * TICK, "about one tick late at most: " + d);
        ticker.advance(Duration.ofSeconds(6));
        assertEquals(0L, m.nextExpiryDelay(TimeUnit.NANOSECONDS));
        m.expireNow();
        assertEquals(Long.MAX_VALUE, m.nextExpiryDelay(TimeUnit.NANOSECONDS));
    }

    // ---- node copies: resize and tree bins (validate by key, design §8.5)

    @Test
    void entriesSurviveResizeAndStillExpire() {
        var m = new ObservableConcurrentHashMap<Integer,Integer>(2, Duration.ofSeconds(1), ticker);
        for (var i = 0; i < 50_000; i++)          // many resizes copy the nodes
            m.put(i, i);
        ticker.advance(Duration.ofMillis(500));
        for (var i = 0; i < 50_000; i += 2)       // refresh half
            m.put(i, -i);
        ticker.advance(Duration.ofMillis(800));
        assertEquals(25_000, m.expireNow());
        for (var i = 0; i < 50_000; i++)
            assertEquals(i % 2 == 0 ? Integer.valueOf(-i) : null, m.get(i));
        ticker.advance(Duration.ofSeconds(1));
        assertEquals(25_000, m.expireNow());
        assertEquals(0, m.mappingCountNoDrain());
    }

    record Collider(int id) implements Comparable<Collider>, Serializable {
        @Override public int hashCode() { return 42; }
        @Override public int compareTo(Collider o) { return Integer.compare(id, o.id); }
    }

    @Test
    void treeBinsExpireAndHide() {
        var m = new ObservableConcurrentHashMap<Collider,String>(256, Duration.ofSeconds(1), ticker);
        for (var i = 0; i < 40; i++)              // one bin, treeified
            m.put(new Collider(i), "v" + i, (i < 20) ? Duration.ofSeconds(1) : NEVER);
        ticker.advance(Duration.ofSeconds(2));
        // put meets the expired TreeNode under the bin lock and reuses it;
        // the write then passes the tick gate and drains the other 19
        assertNull(m.put(new Collider(3), "again"));
        assertEquals(20, m.expiryStats().expiredCount());
        assertNull(m.computeIfPresent(new Collider(4), (k, v) -> "x"));
        assertEquals("m", m.merge(new Collider(5), "m", String::concat));
        assertEquals(0, m.expireNow());
        for (var i = 0; i < 40; i++)
            assertEquals(i == 3 ? "again" : i == 5 ? "m" : i < 20 ? null : "v" + i,
                         m.get(new Collider(i)));          // 20 expired; 3 handled by the writes
        assertEquals(22, m.size());               // 20 never + k3 + k5 (k4 removed)
        ticker.advance(Duration.ofSeconds(2));
        assertEquals(2, m.expireNow());           // default TTL on the two rewrites
        assertEquals(20, m.size());               // the tree may untreeify on the way
    }

    @Test
    void drainTriggeredInsideAComputeNeverTouchesTheLockedBin() {
        var m = new ObservableConcurrentHashMap<Collider,String>(256, NEVER, ticker);
        m.put(new Collider(0), "never");
        m.put(new Collider(1), "short", Duration.ofSeconds(1));    // same bin (hash 42)
        ticker.advance(Duration.ofSeconds(2));
        // the function's read hits the expired entry, which runs the drain
        // while this thread holds the bin lock of the compute
        assertEquals("x", m.computeIfAbsent(new Collider(2), k -> {
            assertNull(m.get(new Collider(1)));
            return "x";
        }));
        assertEquals("x", m.get(new Collider(2)));
        assertEquals("never", m.get(new Collider(0)));
        m.expireNow();                            // the re-queued node is removed now
        assertEquals(2, m.size());
        assertEquals(1, m.expiryStats().expiredCount());
    }

    // ---- serialization

    @Test
    void serializationKeepsRemainingTtlAndSkipsExpired() throws Exception {
        var m = map(Duration.ofMinutes(5));
        m.put("gone", "v", Duration.ofSeconds(1));
        m.put("never", "v", NEVER);
        m.put("hour", "v", Duration.ofHours(1));
        ticker.advance(Duration.ofSeconds(2));

        var bos = new ByteArrayOutputStream();
        try (var out = new ObjectOutputStream(bos)) { out.writeObject(m); }
        @SuppressWarnings("unchecked")
        var copy = (ObservableConcurrentHashMap<String,String>)
            new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray())).readObject();

        assertEquals(Set.of("never", "hour"), copy.keySet());
        assertEquals(Duration.ofMinutes(5), copy.defaultTtl());
        assertEquals(NEVER, copy.getTtl("never"));
        var left = copy.getTtl("hour");
        assertTrue(left.compareTo(Duration.ofMinutes(59)) > 0 && left.compareTo(Duration.ofHours(1)) < 0,
                   left.toString());
    }

    // ---- concurrency

    @Test
    void untimedFastPathHandsOverWhenTheFirstTtlWriteRaces() throws Exception {
        for (var round = 0; round < 20; round++) {
            var m = new ObservableConcurrentHashMap<Integer,Integer>(16, NEVER, ticker);
            int keys = 512, threads = 4;
            var go = new CountDownLatch(1);
            List<Thread> ts = new ArrayList<>();
            List<Throwable> errors = java.util.Collections.synchronizedList(new ArrayList<>());
            for (var t = 0; t < threads; t++) {
                final var ttlWriter = (t == 0);
                var th = new Thread(() -> {
                    try {
                        go.await();
                        var r = ThreadLocalRandom.current();
                        for (var i = 0; i < 20_000; i++) {
                            var k = r.nextInt(keys);
                            if (ttlWriter && i % 4 == 0)
                                m.put(k, -1, Duration.ofSeconds(1));      // the first one creates the index
                            else switch (r.nextInt(4)) {
                                case 0 -> m.put(k, k);
                                case 1 -> m.remove(k);
                                case 2 -> m.replace(k, k + 1);
                                default -> m.putIfAbsent(k, k);
                            }
                        }
                    } catch (Throwable e) {
                        errors.add(e);
                    }
                });
                ts.add(th);
                th.start();
            }
            go.countDown();
            for (var th : ts)
                th.join();
            assertEquals(List.of(), errors);
            // a value of -1 can only come from a TTL write: after its TTL it must be gone,
            // and every value written by a plain put must never expire
            ticker.advance(Duration.ofSeconds(5));
            m.expireNow();
            for (var k = 0; k < keys; k++) {
                var v = m.get(k);
                assertTrue(v == null || v != -1, "TTL entry outlived its TTL: " + k);
                if (v != null)
                    assertEquals(NEVER, m.getTtl(k), "plain write kept a TTL: " + k);
            }
            assertEquals(countIter(m.keySet().iterator()), m.mappingCountNoDrain());
        }
    }

    @Test
    void concurrentWritersReadersAndDrainsKeepCountsConsistent() throws Exception {
        var m = new ObservableConcurrentHashMap<Integer,Integer>(16, Duration.ofSeconds(1), ticker);
        var threads = Math.max(4, Runtime.getRuntime().availableProcessors());
        var keys = 20_000;
        var go = new CountDownLatch(1);
        List<Thread> ts = new ArrayList<>();
        List<Throwable> errors = java.util.Collections.synchronizedList(new ArrayList<>());
        for (var t = 0; t < threads; t++) {
            final var id = t;
            var th = new Thread(() -> {
                try {
                    go.await();
                    var r = ThreadLocalRandom.current();
                    for (var i = 0; i < 200_000; i++) {
                        var k = r.nextInt(keys);
                        switch (r.nextInt(8)) {
                            case 0 -> m.put(k, k, Duration.ofMillis(r.nextInt(1, 3000)));
                            case 1 -> m.remove(k);
                            case 2 -> m.computeIfAbsent(k, x -> x);
                            case 3 -> m.merge(k, 1, Integer::sum);
                            case 4 -> m.compute(k, (x, v) -> v == null ? x : null);
                            case 5 -> { if (id == 0 && i % 1000 == 0) ticker.advance(Duration.ofMillis(50)); }
                            case 6 -> m.size();
                            default -> m.get(k);
                        }
                    }
                } catch (Throwable e) {
                    errors.add(e);
                }
            });
            ts.add(th);
            th.start();
        }
        go.countDown();
        for (var th : ts)
            th.join();
        assertEquals(List.of(), errors);

        // whatever is live now is countable; after everything expires, nothing is left
        var live = 0;
        for (var k = 0; k < keys; k++)
            if (m.get(k) != null) live++;
        assertEquals(live, countIter(m.keySet().iterator()));
        ticker.advance(Duration.ofSeconds(10));
        m.expireNow();
        assertEquals(0, m.mappingCountNoDrain());
        assertTrue(m.isEmpty());
        for (var k = 0; k < keys; k++)
            assertNull(m.get(k));
    }

    /**
     * Shared expiry (writers help the drainer with handed-off batches):
     * with 4 writers inserting distinct keys while time advances, every
     * key must expire exactly once: no duplicate and no lost expiry.
     */
    @Test
    @org.junit.jupiter.api.Timeout(60)
    void sharedExpiryRemovesEveryKeyExactlyOnce() throws Exception {
        ObservableConcurrentHashMap<Integer,Integer> m =
            new ObservableConcurrentHashMap<>(16, Duration.ofNanos(TICK), ticker);
        ConcurrentMap<Integer,Integer> seen = new ConcurrentHashMap<>();
        List<String> dup = java.util.Collections.synchronizedList(new ArrayList<>());
        m.addMapListener(new MapListener<>() {
            public void entryDeleted(MapEvent<Integer,Integer> e) {
                if (!e.isExpired()) dup.add("explicit " + e.getKey());
                else if (seen.merge(e.getKey(), 1, Integer::sum) > 1) dup.add("twice " + e.getKey());
            }
        }, false, Delivery.SYNC_UNDER_LOCK);
        int writers = 4, perWriter = 200_000;
        var done = new java.util.concurrent.atomic.AtomicBoolean();
        var clock = new Thread(() -> {
            while (!done.get()) {
                ticker.advance(TICK / 4);
                Thread.onSpinWait();
            }
        });
        clock.start();
        List<Thread> ts = new ArrayList<>();
        List<Throwable> errors = java.util.Collections.synchronizedList(new ArrayList<>());
        for (var t = 0; t < writers; t++) {
            final var base = t * perWriter;
            var th = new Thread(() -> {
                try {
                    for (var i = 0; i < perWriter; i++)
                        m.put(base + i, i);
                } catch (Throwable e) {
                    errors.add(e);
                }
            });
            ts.add(th);
            th.start();
        }
        for (var th : ts) th.join();
        done.set(true);
        clock.join();
        ticker.advance(TICK * 10);
        m.expireNow();
        assertEquals(List.of(), errors);
        assertEquals(List.of(), dup.subList(0, Math.min(5, dup.size())));
        assertEquals(0, m.mappingCountNoDrain());
        assertEquals(writers * perWriter, seen.size());
        assertEquals(writers * perWriter, m.expiryStats().expiredCount());
    }

    // ---- index compaction (removed nodes must not pile up in the wheel)

    @Test
    void putRemoveChurnWithLongTtlKeepsTheIndexBounded() {
        ObservableConcurrentHashMap<Integer,Integer> m =
            new ObservableConcurrentHashMap<>(16, Duration.ofHours(1), ticker);
        var live = 10_000;
        for (var i = 0; i < live; i++)
            m.put(i, i);
        long maxIndexed = 0;
        for (var i = 0; i < 2_000_000; i++) {
            Integer k = live + (i & 0xFFFF);
            m.put(k, k);
            m.remove(k);
            if ((i & 0x3FFF) == 0) {                 // a tick every 16k removals
                ticker.advance(TICK);
                maxIndexed = Math.max(maxIndexed, m.indexStats()[0]);
            }
        }
        m.expireNow();
        var st = m.indexStats();
        assertTrue(st[1] > 0, "no compaction sweep ran");
        assertTrue(st[0] <= 2L * live + ObservableConcurrentHashMap.WHEEL_SLOTS, "index after drain: " + st[0]);
        // between ticks garbage grows by one tick's removals, plus a sweep's lag
        assertTrue(maxIndexed < 4L * live + ObservableConcurrentHashMap.WHEEL_SLOTS + 2 * 0x4000,
                   "index peaked at " + maxIndexed);
        assertEquals(live, m.size());
    }

    @Test
    void compactionKeepsLiveEntriesAndTheirStandInsAfterResize() {
        // tiny initial capacity: the live keys are copied by several resizes,
        // so the wheel references the originals, not the table's copies
        ObservableConcurrentHashMap<Integer,Integer> m =
            new ObservableConcurrentHashMap<>(16, Duration.ofHours(1), ticker);
        var live = 5_000;
        // scrambled keys (an odd multiplier is a bijection): bins hold several
        // nodes with mixed split bits, so transfer copies most of them
        // (sequential keys would give one node per bin, which is moved, not copied)
        for (var i = 0; i < live; i++)
            m.put(i * 0x61C88647, i, Duration.ofNanos(3 * TICK));
        for (var i = 0; i < 200_000; i++) {     // churn on other keys: triggers sweeps
            Integer k = (1_000_000 + (i & 0xFFF)) * 0x61C88647;
            m.put(k, k);
            m.remove(k);
            if ((i & 0xFFFF) == 0)
                m.expireNow();
        }
        m.expireNow();
        assertTrue(m.indexStats()[1] > 0, "no compaction sweep ran");
        assertEquals(live, m.mappingCountNoDrain());
        ticker.advance(5 * TICK);
        m.expireNow();
        assertEquals(live, m.expiryStats().expiredCount());
        assertEquals(0, m.mappingCountNoDrain());
    }

    @Test
    void bulkOperationsHideExpiredEntriesBeforeTheyAreRemoved() {
        var m = map(NEVER);
        for (var i = 0; i < 100; i++)
            m.put("k" + i, "v" + i, (i % 2 == 0) ? Duration.ofSeconds(1) : NEVER);
        ticker.advance(Duration.ofSeconds(2));
        // nothing below drains: the 50 expired entries are still in the table
        assertEquals(100, m.mappingCountNoDrain());
        assertEquals(50, m.reduceValuesToLong(Long.MAX_VALUE, v -> 1L, 0L, Long::sum));   // sequential
        assertEquals(50, m.reduceValuesToLong(1, v -> 1L, 0L, Long::sum));                // parallel
        var n = new java.util.concurrent.atomic.LongAdder();
        m.forEach(Long.MAX_VALUE, (k, v) -> n.increment());
        m.forEach(1, (k, v) -> n.increment());
        assertEquals(100, n.sum());
        assertNull(m.search(Long.MAX_VALUE, (k, v) -> k.equals("k0") ? k : null));
        assertEquals("k1", m.search(Long.MAX_VALUE, (k, v) -> k.equals("k1") ? k : null));
        int[] it = {0};
        m.values().forEach(v -> it[0]++);                // Traverser path
        assertEquals(50, it[0]);
        assertEquals(100, m.mappingCountNoDrain());
    }

    // ---- absent-only fast paths search the whole bin (chain and tree)

    /** Keys that all land in one bin; Comparable so a TreeBin orders them. */
    record Col(int id) implements Comparable<Col> {
        @Override public int hashCode() { return 42; }
        @Override public int compareTo(Col o) { return Integer.compare(id, o.id); }
    }

    @Test
    void absentOnlyFastPathsSeeEveryNodeOfTheBinAndSkipExpiredOnes() {
        for (var keys : new int[] {4, 12}) {          // 4: a chain; 12: a TreeBin (capacity 64)
            var ticker = new ManualTicker();
            ExpiringMap<Col,String> m = new ObservableConcurrentHashMap<>(64, NEVER, ticker);
            for (var i = 0; i < keys; i++)          // odd ids expire, even ids never do
                m.put(new Col(i), "v" + i, (i % 2 == 1) ? Duration.ofSeconds(1) : NEVER);
            var last = new Col(keys - 2);      // the bin's last never / expiring keys
            var lastOdd = new Col(keys - 1);
            // hits on a node that is not the bin's first: value returned, function not called
            assertEquals("v" + last.id(), m.putIfAbsent(last, "x"));
            assertEquals("v" + last.id(), m.computeIfAbsent(last, k -> { throw new AssertionError("called"); }));
            assertEquals("v" + lastOdd.id(), m.putIfAbsent(lastOdd, "x"));
            ticker.advance(Duration.ofSeconds(2));
            // expired nodes count as absent, wherever they are in the bin
            assertNull(m.putIfAbsent(lastOdd, "new"), "bin of " + keys);
            assertEquals("new", m.get(lastOdd));
            assertEquals("computed", m.computeIfAbsent(new Col(1), k -> "computed"));
            assertEquals("v" + last.id(), m.putIfAbsent(last, "x"));
        }
    }

    @Test
    void absentOnlyFastPathsWithoutTtlsSeeEveryNodeOfTheBin() {
        var m = new ObservableConcurrentHashMap<Col,String>(64);
        for (var i = 0; i < 12; i++) {
            m.put(new Col(i), "v" + i);
            for (var j = 0; j <= i; j++) {             // chain first, then a TreeBin
                assertEquals("v" + j, m.putIfAbsent(new Col(j), "x"));
                final var jj = j;
                assertEquals("v" + j, m.computeIfAbsent(new Col(j), k -> "y" + jj));
            }
        }
        assertNull(m.putIfAbsent(new Col(99), "z"));
        assertEquals(13, m.size());
    }

    @Test
    void compactionStillSweepsAfterMostEntriesAreRemoved() {
        // a sweep at a high level must not stop later sweeps: removed nodes stay
        // counted as indexed, so the index never grows past that level again
        ObservableConcurrentHashMap<Integer,Integer> m =
            new ObservableConcurrentHashMap<>(16, Duration.ofHours(1), ticker);
        m.expiryShards = 1;
        var n = 50_000;
        for (var i = 0; i < n; i++)
            m.put(i, i);
        // remove/re-put churn in small batches, each followed by a full drain,
        // until a sweep has run: it ends (sweptAt) with about n nodes indexed
        long sweeps = 0;
        for (int i = 0, batches = 0; sweeps == 0; i = (i + 1_000) % n) {
            assertTrue(++batches < 1_000, "no compaction sweep ran during the churn");
            for (var k = i; k < i + 1_000; k++) {
                m.remove(k);
                m.put(k, k);
            }
            ticker.advance(TICK);
            m.expireNow();
            sweeps = m.indexStats()[1];
        }
        for (var i = 100; i < n; i++)                // now remove almost everything
            m.remove(i);
        for (var t = 0; t < 4; t++) {
            ticker.advance(TICK);
            m.expireNow();
        }
        var st = m.indexStats();
        assertTrue(st[1] > sweeps, "no sweep after the removals");
        assertTrue(st[0] <= 2L * 100 + ObservableConcurrentHashMap.WHEEL_SLOTS
                   + ObservableConcurrentHashMap.COMPACT_SLACK, "index kept " + st[0] + " nodes");
        assertEquals(100, m.size());
    }
}
