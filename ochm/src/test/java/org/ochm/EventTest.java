package org.ochm;

import static org.junit.jupiter.api.Assertions.*;
import static org.ochm.MapEvent.Cause.EXPIRED;
import static org.ochm.MapEvent.Cause.EXPLICIT;
import static org.ochm.MapEvent.ENTRY_DELETED;
import static org.ochm.MapEvent.ENTRY_INSERTED;
import static org.ochm.MapEvent.ENTRY_UPDATED;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class EventTest {

    static final Duration NEVER = ExpiringMap.EXPIRY_NEVER;

    final ManualTicker ticker = new ManualTicker();

    ExpiringMap<String,Integer> map() {
        return new ObservableConcurrentHashMap<>(16, NEVER, ticker);
    }

    @Test
    void basicWritesFireOneEventEach() {
        var m = map();
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        m.put("a", 1);
        m.put("a", 2);
        m.putIfAbsent("a", 9);                // present: no event
        m.putIfAbsent("b", 1);
        m.replace("b", 5, 6);                 // no match: no event
        m.replace("b", 1, 2);
        m.replace("b", 3);
        m.remove("a");
        m.remove("zz");                       // absent: no event
        m.remove("b", 99);                    // no match: no event
        assertEquals(List.of("I a null->1", "U a 1->2", "I b null->1",
                             "U b 1->2", "U b 2->3", "D a 2->null"), r.take());
        var e = r.raw.get(0);
        assertSame(m, e.getSource());
        assertEquals(ENTRY_INSERTED, e.getId());
        assertEquals(EXPLICIT, e.getCause());
        assertFalse(e.isSynthetic());
    }

    @Test
    void computeFamilyAndMerge() {
        var m = map();
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        m.computeIfAbsent("a", k -> 1);
        m.computeIfAbsent("a", k -> 2);       // present: no event
        m.computeIfAbsent("n", k -> null);    // nothing inserted
        m.computeIfPresent("a", (k, v) -> v + 1);
        m.computeIfPresent("a", (k, v) -> null);
        m.compute("c", (k, v) -> 1);
        m.compute("c", (k, v) -> v + 1);
        m.compute("c", (k, v) -> null);
        m.compute("c", (k, v) -> null);       // absent stays absent: no event
        m.merge("d", 1, Integer::sum);
        m.merge("d", 1, Integer::sum);
        m.merge("d", 1, (a, b) -> null);
        assertEquals(List.of("I a null->1", "U a 1->2", "D a 2->null",
                             "I c null->1", "U c 1->2", "D c 2->null",
                             "I d null->1", "U d 1->2", "D d 2->null"), r.take());
    }

    @Test
    void viewsAndIteratorsReportExplicitDeletes() {
        var m = map();
        for (var i = 0; i < 5; i++) m.put("k" + i, i);
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        m.keySet().remove("k0");
        m.values().remove(1);
        m.entrySet().removeIf(e -> e.getValue() == 2);
        var it = m.keySet().iterator();
        while (it.hasNext()) if (it.next().equals("k3")) it.remove();
        m.replaceAll((k, v) -> v * 10);
        assertEquals(List.of("D k0 0->null", "D k1 1->null", "D k2 2->null",
                             "D k3 3->null", "U k4 4->40"), r.take());
    }

    @Test
    void expiryFiresOneSyntheticDeleteWhenTheEntryIsRemoved() {
        var m = map();
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        m.put("a", 1, Duration.ofSeconds(1));
        r.take();
        ticker.advance(Duration.ofSeconds(2));
        assertEquals(List.of(), r.take());        // lazy: nothing until removal
        m.expireNow();
        m.expireNow();
        assertEquals(List.of("D(X) a 1->null"), r.take());
        var e = r.raw.get(r.raw.size() - 1);
        assertTrue(e.isSynthetic());
        assertEquals(EXPIRED, e.getCause());
    }

    @Test
    void writeOverAnExpiredEntryReportsTheExpiryFirst() {
        var m = map();
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        List<String> ks = List.of("put", "cia", "cmp", "mrg", "rep", "rem");
        for (var i = 0; i < ks.size(); i++)          // key i expires after i+1 seconds
            m.put(ks.get(i), 1, Duration.ofSeconds(i + 1));
        r.take();
        // each step expires exactly one key, so the write (not a drain) meets it
        ticker.advance(Duration.ofMillis(1500)); m.put("put", 2);
        ticker.advance(Duration.ofSeconds(1));   m.computeIfAbsent("cia", k -> 2);
        ticker.advance(Duration.ofSeconds(1));   m.compute("cmp", (k, v) -> v == null ? 2 : -1);
        ticker.advance(Duration.ofSeconds(1));   m.merge("mrg", 2, Integer::sum);
        ticker.advance(Duration.ofSeconds(1));   m.replace("rep", 2);
        ticker.advance(Duration.ofSeconds(1));   m.remove("rem");
        assertEquals(List.of(
            "D(X) put 1->null", "I put null->2",
            "D(X) cia 1->null", "I cia null->2",
            "D(X) cmp 1->null", "I cmp null->2",
            "D(X) mrg 1->null", "I mrg null->2",
            "D(X) rep 1->null",
            "D(X) rem 1->null"), r.take());
    }

    @Test
    void alreadyPastTtlReportsExpiry() {
        var m = map();
        m.put("a", 1);
        m.put("b", 1);
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        m.put("a", 2, Duration.ZERO);
        m.setTtl("b", Duration.ofSeconds(-1));
        m.put("c", 1, Duration.ZERO);             // nothing existed: no event
        assertEquals(List.of("D(X) a 1->null", "D(X) b 1->null"), r.take());
    }

    @Test
    void readsNeverFireEvents() {
        var m = map();
        m.put("a", 1);
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        m.get("a"); m.containsKey("a"); m.getOrDefault("x", 0);
        m.forEach((k, v) -> {}); m.size(); m.keySet().iterator().next();
        m.setTtl("a", Duration.ofMinutes(5));    // TTL change only: no event
        assertEquals(List.of(), r.take());
    }

    @Test
    void liteRegistrationsGetNoValues() {
        var m = map();
        var lite = new Recorder<String,Integer>();
        var std = new Recorder<String,Integer>();
        m.addMapListener(lite, true, Delivery.SYNC_AFTER_LOCK);
        m.addMapListener(std);
        m.put("a", 1);
        m.put("a", 2);
        assertEquals(List.of("I a null->null", "U a null->null"), lite.take());
        assertEquals(List.of("I a null->1", "U a 1->2"), std.take());
    }

    @Test
    void keyListenersSeeOnlyTheirKey() {
        var m = map();
        var all = new Recorder<String,Integer>();
        var onA = new Recorder<String,Integer>();
        m.addMapListener(all);
        m.addKeyListener(onA, "a");
        m.put("a", 1);
        m.put("b", 1);
        m.remove("a");
        assertEquals(List.of("I a null->1", "I b null->1", "D a 1->null"), all.take());
        assertEquals(List.of("I a null->1", "D a 1->null"), onA.take());
        m.removeKeyListener(onA, "a");
        m.put("a", 3);
        assertEquals(List.of(), onA.take());
    }

    @Test
    void reRegistrationReplacesOptionsAndRemovalStopsEvents() {
        var m = map();
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        m.addMapListener(r, true, Delivery.SYNC_AFTER_LOCK);   // now lite, still once
        m.put("a", 1);
        assertEquals(List.of("I a null->null"), r.take());
        m.removeMapListener(r);
        m.put("a", 2);
        m.remove("a");
        assertEquals(List.of(), r.take());
    }

    @Test
    void clearEventModes() {
        var m = map();
        var r = new Recorder<String,Integer>();
        m.addMapListener(r);
        m.put("a", 1); m.put("b", 2, Duration.ofSeconds(1));
        r.take();
        m.clear();                                         // NONE is the default (D6)
        assertEquals(List.of(), r.take());
        assertEquals(0, r.cleared);

        m.setClearEvents(ClearEvents.PER_ENTRY);
        m.put("a", 1); m.put("b", 2, Duration.ofSeconds(1));
        r.take();
        ticker.advance(Duration.ofSeconds(2));             // b expired, not yet removed
        m.clear();
        var got = r.take();
        Collections.sort(got);
        assertEquals(List.of("D a 1->null", "D(X) b 2->null"), got);
        assertTrue(m.isEmpty());

        m.setClearEvents(ClearEvents.CLEARED);
        var onKey = new Recorder<String,Integer>();
        m.addKeyListener(onKey, "z");
        m.put("a", 1);
        r.take();
        m.clear();
        assertEquals(List.of(), r.take());
        assertEquals(1, r.cleared);
        assertEquals(1, onKey.cleared);
    }

    @Test
    void listenerWritesAreFlattenedNotNested() {
        var m = map();
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        var depth = new AtomicInteger();
        m.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<String,Integer> e) {
                assertEquals(1, depth.incrementAndGet(), "nested delivery");
                seen.add(e.getKey());
                if (e.getKey().length() < 3)
                    m.put(e.getKey() + "x", 0);        // writes from inside a listener
                depth.decrementAndGet();
            }
        });
        m.put("a", 1);
        assertEquals(List.of("a", "ax", "axx"), seen);
        assertEquals(3, m.size());
    }

    @Test
    void listenerExceptionsDoNotBreakTheMap() {
        var m = map();
        var r = new Recorder<String,Integer>();
        m.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<String,Integer> e) { throw new IllegalStateException("boom"); }
        });
        m.addMapListener(r);
        assertNull(m.put("a", 1));
        assertEquals(1, m.get("a"));
        assertEquals(List.of("I a null->1"), r.take());
    }

    @Test
    void asyncNeedsAFactory() {
        var m = map();
        assertThrows(IllegalStateException.class,
                     () -> m.addMapListener(new Recorder<>(), false, Delivery.ASYNC));
    }

    @Test
    @Timeout(10)
    void listenerCallingIntoMaintenanceDuringADrainDoesNotHang() {
        var m = map();
        m.addMapListener(new MapListener<>() {
            public void entryDeleted(MapEvent<String,Integer> e) {
                m.expireNow();
                m.nextExpiryDelay(TimeUnit.MILLISECONDS);
                m.put("from-listener", 1);
            }
        });
        for (var i = 0; i < 10; i++) m.put("k" + i, i, Duration.ofSeconds(1));
        ticker.advance(Duration.ofSeconds(2));
        assertEquals(10, m.expireNow());
        assertEquals(1, m.size());
    }

    @Test
    void underLockDeliveryRunsBeforeTheWriteReturnsAndAfterLockAfter() {
        var m = map();
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        m.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<String,Integer> e) { order.add("A"); }
        }, false, Delivery.SYNC_UNDER_LOCK);
        m.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<String,Integer> e) { order.add("B"); }
        });
        m.put("a", 1);                       // empty bin: CAS path with the pre-locked node
        m.put("a" , 2);
        m.computeIfAbsent("q", k -> 1);      // reservation path
        assertEquals(List.of("A", "B", "A", "B"), order);
    }

    /**
     * Per-key order and exactly-once, across threads, including expiry by
     * drains: a mode-A listener replays the events into its own model and
     * checks every transition; at the end the model equals the map.
     */
    @Test
    void underLockEventsReplayToTheExactMapState() throws Exception {
        var m = new ObservableConcurrentHashMap<Integer,Integer>(16, NEVER, ticker);
        Map<Integer,Integer> model = new java.util.concurrent.ConcurrentHashMap<>();
        List<String> violations = Collections.synchronizedList(new ArrayList<>());
        m.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<Integer,Integer> e) {
                if (model.putIfAbsent(e.getKey(), e.getNewValue()) != null)
                    violations.add("insert over present " + e);
            }
            public void entryUpdated(MapEvent<Integer,Integer> e) {
                if (!model.replace(e.getKey(), e.getOldValue(), e.getNewValue()))
                    violations.add("update mismatch " + e + " model=" + model.get(e.getKey()));
            }
            public void entryDeleted(MapEvent<Integer,Integer> e) {
                if (!model.remove(e.getKey(), e.getOldValue()))
                    violations.add("delete mismatch " + e + " model=" + model.get(e.getKey()));
            }
        }, false, Delivery.SYNC_UNDER_LOCK);

        var threads = Math.max(4, Runtime.getRuntime().availableProcessors());
        var keys = 2_000;
        var go = new CountDownLatch(1);
        List<Thread> ts = new ArrayList<>();
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
        for (var t = 0; t < threads; t++) {
            final var id = t;
            var th = new Thread(() -> {
                try {
                    go.await();
                    var r = ThreadLocalRandom.current();
                    for (var i = 0; i < 100_000; i++) {
                        var k = r.nextInt(keys);
                        var v = r.nextInt(1000);
                        switch (r.nextInt(10)) {
                            case 0 -> m.put(k, v);
                            case 1 -> m.put(k, v, Duration.ofMillis(r.nextInt(1, 2000)));
                            case 2 -> m.remove(k);
                            case 3 -> m.computeIfAbsent(k, x -> v);
                            case 4 -> m.computeIfPresent(k, (x, o) -> o % 7 == 0 ? null : o + 1);
                            case 5 -> m.compute(k, (x, o) -> o == null ? Integer.valueOf(v) : (o % 5 == 0 ? null : Integer.valueOf(o + 1)));
                            case 6 -> m.merge(k, 1, (a, b) -> a % 11 == 0 ? null : a + b);
                            case 7 -> m.replace(k, v);
                            case 8 -> { if (id == 0 && i % 500 == 0) ticker.advance(Duration.ofMillis(100)); }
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
        assertEquals(List.of(), violations.subList(0, Math.min(5, violations.size())));

        ticker.advance(Duration.ofSeconds(5));
        m.expireNow();                       // remaining TTL entries expire: events too
        Map<Integer,Integer> actual = new HashMap<>();
        m.forEach(actual::put);
        assertEquals(actual, new HashMap<>(model));
        assertEquals(List.of(), violations);
        for (var e : actual.entrySet())
            assertTrue(Objects.equals(m.getTtl(e.getKey()), NEVER));
    }

    // ---- listener Errors (not RuntimeExceptions) must not corrupt the map

    /** Throws an AssertionError on its first event of the given kind, counts the rest. */
    static final class FailingOnce implements MapListener<String,Integer> {
        final int failOn;
        boolean failed;
        final AtomicInteger seen = new AtomicInteger(), expired = new AtomicInteger();
        FailingOnce(int failOn) { this.failOn = failOn; }
        void maybeFail(MapEvent<String,Integer> e) {
            seen.incrementAndGet();
            if (e.isExpired()) expired.incrementAndGet();
            if (e.getId() == failOn && !failed) {
                failed = true;
                throw new AssertionError("listener bug");
            }
        }
        @Override public void entryInserted(MapEvent<String,Integer> e) { maybeFail(e); }
        @Override public void entryDeleted(MapEvent<String,Integer> e) { maybeFail(e); }
    }

    @Test
    void aListenerErrorOnAWriteStillIndexesCountsAndNotifiesTheOthers() {
        for (var mode : new Delivery[] {Delivery.SYNC_AFTER_LOCK, Delivery.SYNC_UNDER_LOCK}) {
            var m = new ObservableConcurrentHashMap<String,Integer>(16, Duration.ofSeconds(1), ticker);
            var failing = new FailingOnce(ENTRY_INSERTED);
            var other = new FailingOnce(-1);
            m.addMapListener(failing, false, mode);
            m.addMapListener(other, false, mode);
            var err = assertThrows(AssertionError.class, () -> m.put("k", 1), mode.toString());
            assertEquals("listener bug", err.getMessage());
            assertEquals(1, other.seen.get(), mode + ": the other listener still got the insert");
            assertEquals(1, m.size(), mode + ": the entry was counted");
            assertEquals(1, m.get("k"), mode.toString());
            ticker.advance(Duration.ofSeconds(3));
            assertEquals(1, m.expireNow(), mode + ": the entry was indexed, so it expires");
            assertEquals(0, m.size(), mode.toString());
            assertEquals(1, other.expired.get(), mode + ": its expiry was reported");
        }
    }

    @Test
    void aListenerErrorDuringExpiryStillRemovesTheWholeBatch() {
        var m = new ObservableConcurrentHashMap<String,Integer>(16, Duration.ofSeconds(1), ticker);
        var failing = new FailingOnce(ENTRY_DELETED);
        m.addMapListener(failing, false, Delivery.SYNC_AFTER_LOCK);
        for (var i = 0; i < 50; i++)
            m.put("k" + i, i);
        ticker.advance(Duration.ofSeconds(3));
        assertThrows(AssertionError.class, m::expireNow);      // reported after the batch
        m.expireNow();                                          // whatever the first call left
        assertEquals(0, m.size(), "no expired entry was dropped from the index");
        assertEquals(50, m.expiryStats().expiredCount());
        assertEquals(50, failing.expired.get(), "each expiry reported once");
    }

    @Test
    void aListenerErrorDuringClearStillClearsEverything() {
        var m = map();
        m.setClearEvents(ClearEvents.PER_ENTRY);
        var failing = new FailingOnce(ENTRY_DELETED);
        m.addMapListener(failing, false, Delivery.SYNC_AFTER_LOCK);
        for (var i = 0; i < 100; i++)
            m.put("k" + i, i);
        assertThrows(AssertionError.class, m::clear);
        assertEquals(0, m.size());
        assertTrue(m.isEmpty());
        assertEquals(200, failing.seen.get(), "100 inserts, then 100 deletes: all delivered");
    }
}
