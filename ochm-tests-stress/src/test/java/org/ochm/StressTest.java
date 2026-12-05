package org.ochm;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import org.junit.jupiter.api.Test;

/**
 * Randomized, multi-threaded stress tests on the real clock.
 *
 * <p><b>Model check.</b> Each worker owns a disjoint key range and keeps a
 * sequential model of it (value, write time window, TTL). Every operation's
 * result is checked against the model while other workers, the drainer, the
 * timekeeper and resizes run concurrently. Expiry is time-based, so the model
 * has three answers for a timed entry: certainly visible (the read ended
 * before write start + TTL; ochm never expires early), certainly gone (the
 * read started at or after write end + TTL + 2 ticks + the cached-clock lag),
 * or either, in which case the map's answer is accepted and the model follows
 * it. Extra workers hammer a small set of shared keys without a model, to add
 * bin contention.
 *
 * <p><b>Event check.</b> Listeners in all three delivery modes are registered.
 * The under-lock and async ones (per-key order) replay events into shadow maps
 * and must never see an impossible transition; at quiescence, after every
 * timed entry expired, both shadows equal the map. All modes see the same
 * number of events, and the EXPIRED deletes equal {@code expiredCount}.
 *
 * <p>{@code -Dstress.seconds=N} sets the run time of each test (default 6).
 */
class StressTest {

    static final long SECONDS = Long.getLong("stress.seconds", 6);
    static final long TICK = 1L << ObservableConcurrentHashMap.TICK_SHIFT;
    static final int THREADS = Math.max(4, Runtime.getRuntime().availableProcessors());
    /** Async delivery must keep up with THREADS writers: the event shadows need every event. */
    static final int EVENT_THREADS = Math.max(4, THREADS / 2);
    /** Per event thread; -Dstress.eventQueue=256 forces rejections, to exercise their checks. */
    static final int EVENT_QUEUE = Integer.getInteger("stress.eventQueue", 1 << 18);
    static final int OWNED_KEYS = 2_000;        // per owner thread
    static final int SHARED_KEYS = 64;
    static final long DEFAULT_TTL = Duration.ofMillis(400).toNanos();
    static final long NEVER = -1;

    // ------------------------------------------------------------------ model

    /** What a worker knows about one of its keys. ttl < 0: never expires. */
    record M(int v, long ws, long we, long ttl) {}

    enum Seen { ABSENT, ALIVE, EXPIRED, EITHER }

    static Seen classify(M m, long qs, long qe, long lag) {
        if (m == null) return Seen.ABSENT;
        if (m.ttl < 0 || qe < m.ws + m.ttl) return Seen.ALIVE;
        if (qs >= m.we + m.ttl + 2 * TICK + lag) return Seen.EXPIRED;
        return Seen.EITHER;
    }

    /** Checks an observed value (null = absent) against the model; returns the model after it. */
    static M check(String what, int key, Integer observed, M m, Seen s, Errors err) {
        switch (s) {
            case ABSENT -> { if (observed != null) err.add(what + " " + key + ": expected absent, got " + observed); return null; }
            case ALIVE -> {
                if (observed == null || observed != m.v) err.add(what + " " + key + ": expected " + m.v + " (alive), got " + observed);
                return m;
            }
            case EXPIRED -> { if (observed != null) err.add(what + " " + key + ": expected expired, got " + observed + " (model " + m + ")"); return null; }
            default -> {
                if (observed == null) return null;
                if (observed != m.v) err.add(what + " " + key + ": expected " + m.v + " or absent, got " + observed);
                return m;
            }
        }
    }

    static final class Errors {
        final Queue<String> list = new ConcurrentLinkedQueue<>();
        final LongAdder count = new LongAdder();
        void add(String s) { count.increment(); if (list.size() < 20) list.add(s); }
        void assertNone(String context) {
            assertEquals(0, count.sum(), context + ": " + count.sum() + " errors, first: " + list);
        }
    }

    static Duration randomTtl(SplittableRandom r) {
        return r.nextInt(5) == 0 ? ExpiringMap.EXPIRY_NEVER
                                 : Duration.ofMillis(50 + r.nextInt(1450));
    }

    static long ttlNanos(Duration d) {
        return d.equals(ExpiringMap.EXPIRY_NEVER) ? NEVER : d.toNanos();
    }

    /** One worker's randomized operations on its own keys, checked against its model. */
    static final class Owner implements Runnable {
        final Cache<Integer, Integer> c;
        final int id;
        final java.util.function.IntUnaryOperator keyOf;   // owner-wide index -> key
        final long lag;
        final AtomicBoolean stop;
        final Errors err;
        final Map<Integer, M> model = new HashMap<>();
        final SplittableRandom r;
        long ops;
        int counter;

        Owner(Cache<Integer, Integer> c, int id, long lag, AtomicBoolean stop, Errors err, long seed,
              java.util.function.IntUnaryOperator keyOf) {
            this.c = c; this.id = id; this.keyOf = keyOf;
            this.lag = lag; this.stop = stop; this.err = err; this.r = new SplittableRandom(seed);
        }

        /** The key of this owner's i-th key (0 <= i < OWNED_KEYS). */
        int key(int i) { return keyOf.applyAsInt(id * OWNED_KEYS + i); }

        int fresh() { return (id << 22) | (++counter & 0x3FFFFF) | 1; }   // never 0, unique per owner

        public void run() {
            try {
                while (!stop.get()) { step(); ops++; }
            } catch (Throwable t) {
                err.add("owner " + id + " threw " + t);
            }
        }

        void step() {
            var k = key(r.nextInt(OWNED_KEYS));
            var m = model.get(k);
            var qs = System.nanoTime();
            M after;
            switch (r.nextInt(13)) {
                case 0, 1, 2 -> {                                   // get
                    var o = c.get(k);
                    after = check("get", k, o, m, classify(m, qs, System.nanoTime(), lag), err);
                }
                case 3 -> {                                         // put, default TTL
                    var v = fresh();
                    var o = c.put(k, v);
                    var qe = System.nanoTime();
                    check("put", k, o, m, classify(m, qs, qe, lag), err);
                    after = new M(v, qs, qe, DEFAULT_TTL);
                }
                case 4 -> {                                         // put with a TTL
                    var v = fresh();
                    var ttl = randomTtl(r);
                    var o = c.put(k, v, ttl);
                    var qe = System.nanoTime();
                    check("put(ttl)", k, o, m, classify(m, qs, qe, lag), err);
                    after = new M(v, qs, qe, ttlNanos(ttl));
                }
                case 5 -> {                                         // putIfAbsent
                    var v = fresh();
                    var o = c.putIfAbsent(k, v);
                    var qe = System.nanoTime();
                    var prior = check("putIfAbsent", k, o, m, classify(m, qs, qe, lag), err);
                    after = (o == null) ? new M(v, qs, qe, DEFAULT_TTL) : prior;
                }
                case 6 -> {                                         // remove
                    var o = c.remove(k);
                    check("remove", k, o, m, classify(m, qs, System.nanoTime(), lag), err);
                    after = null;
                }
                case 7 -> {                                         // replace
                    var v = fresh();
                    var o = c.replace(k, v);
                    var qe = System.nanoTime();
                    check("replace", k, o, m, classify(m, qs, qe, lag), err);
                    after = (o == null) ? null : new M(v, qs, qe, DEFAULT_TTL);
                }
                case 8 -> {                                         // replace(k, expected, new)
                    var v = fresh();
                    int expected = m != null ? m.v : fresh();
                    var ok = c.replace(k, expected, v);
                    var qe = System.nanoTime();
                    var s = classify(m, qs, qe, lag);
                    if (ok) {
                        if (s == Seen.ABSENT || s == Seen.EXPIRED) err.add("replace3 " + k + ": succeeded on " + s);
                        after = new M(v, qs, qe, DEFAULT_TTL);
                    } else {
                        if (s == Seen.ALIVE) err.add("replace3 " + k + ": failed on a live matching entry " + m);
                        after = null;
                    }
                }
                case 9 -> {                                         // compute
                    var v = fresh();
                    var delete = r.nextInt(4) == 0;
                    var seen = new Integer[1];
                    int[] calls = {0};
                    var res = c.compute(k, (kk, old) -> { calls[0]++; seen[0] = old; return delete ? null : v; });
                    var qe = System.nanoTime();
                    if (calls[0] != 1) err.add("compute " + k + ": function called " + calls[0] + " times");
                    check("compute(old)", k, seen[0], m, classify(m, qs, qe, lag), err);
                    if (delete ? res != null : res == null || res != v) err.add("compute " + k + ": returned " + res);
                    after = delete ? null : new M(v, qs, qe, DEFAULT_TTL);
                }
                case 10 -> {                                        // computeIfAbsent
                    var v = fresh();
                    boolean[] called = {false};
                    var res = c.computeIfAbsent(k, kk -> { called[0] = true; return v; });
                    var qe = System.nanoTime();
                    var s = classify(m, qs, qe, lag);
                    if (called[0]) {
                        check("computeIfAbsent(absent)", k, null, m, s, err);
                        if (res == null || res != v) err.add("computeIfAbsent " + k + ": returned " + res);
                        after = new M(v, qs, qe, DEFAULT_TTL);
                    } else {
                        after = check("computeIfAbsent(hit)", k, res, m, s, err);
                    }
                }
                case 11 -> {                                        // merge: old + v, or v if absent
                    var v = fresh();
                    var res = c.merge(k, v, Integer::sum);
                    var qe = System.nanoTime();
                    var s = classify(m, qs, qe, lag);
                    if (res == null) { err.add("merge " + k + ": returned null"); after = null; }
                    else {
                        var wasPresent = m != null && res == m.v + v;
                        var wasAbsent = res == v;
                        if (!wasPresent && !wasAbsent) err.add("merge " + k + ": returned " + res + ", model " + m + " + " + v);
                        else if (wasAbsent && !wasPresent) check("merge(absent)", k, null, m, s, err);
                        else if (wasPresent && !wasAbsent && (s == Seen.ABSENT || s == Seen.EXPIRED))
                            err.add("merge " + k + ": merged into an entry that was " + s);
                        after = new M(res, qs, qe, DEFAULT_TTL);
                    }
                }
                default -> {                                        // setTtl
                    var ttl = randomTtl(r);
                    var ok = c.setTtl(k, ttl);
                    var qe = System.nanoTime();
                    var s = classify(m, qs, qe, lag);
                    if (ok) {
                        if (s == Seen.ABSENT || s == Seen.EXPIRED) err.add("setTtl " + k + ": succeeded on " + s);
                        after = m == null ? null : new M(m.v, qs, qe, ttlNanos(ttl));
                    } else {
                        if (s == Seen.ALIVE) err.add("setTtl " + k + ": failed on a live entry " + m);
                        after = null;
                    }
                }
            }
            if (after == null) model.remove(k); else model.put(k, after);
        }
    }

    /** Unchecked random writes to a few shared keys: contention, and events from many threads. */
    static Runnable sharedWriter(Cache<Integer, Integer> c, AtomicBoolean stop, Errors err, long seed, LongAdder ops) {
        return () -> {
            var r = new SplittableRandom(seed);
            try {
                while (!stop.get()) {
                    var k = r.nextInt(SHARED_KEYS);
                    var v = r.nextInt(Integer.MAX_VALUE) | 1;
                    switch (r.nextInt(6)) {
                        case 0 -> c.put(k, v);
                        case 1 -> c.put(k, v, randomTtl(r));
                        case 2 -> c.remove(k);
                        case 3 -> c.merge(k, v, Integer::sum);
                        case 4 -> c.compute(k, (kk, o) -> o == null ? v : null);
                        default -> c.get(k);
                    }
                    ops.increment();
                }
            } catch (Throwable t) {
                err.add("shared writer threw " + t);
            }
        };
    }

    // ------------------------------------------------------------------ tests

    /**
     * How a model-checked run lays out its keys and expiry index. Keys are the
     * owner-wide index j mapped by keyOf (distinct for distinct j, never one of
     * the shared keys 0..63); shards 0 is the default (one per 4 CPUs).
     */
    record Variant(String name, java.util.function.IntUnaryOperator keyOf, int shards) {}

    static final Variant PLAIN = new Variant("plain", j -> 1_000_000 + j, 0);

    /**
     * Keys whose spread hashes have only 8 distinct low-16-bit patterns: with a
     * table of up to 65536 bins, every key lands in one of 8 bins, so the
     * bins become tree bins (Integer is Comparable) holding thousands of
     * entries, and resizes split and untreeify them. For x = j + 1 < 2^15,
     * key = (x << 16) | ((x & 0xFFFF) ^ (x & 7)) has spread low bits x & 7.
     */
    static final Variant COLLIDING = new Variant("colliding", j -> {
        int x = j + 1;
        if (x >= 1 << 15) throw new IllegalArgumentException("too many owner keys for COLLIDING: " + x);
        return (x << 16) | ((x & 0xFFFF) ^ (x & 7));
    }, 0);

    /** Eight expiry shards whatever the CPU count: shard hand-offs and cross-shard compaction. */
    static final Variant EIGHT_SHARDS = new Variant("8 shards", j -> 1_000_000 + j, 8);

    @Test
    void modelCheckedWithoutTimekeeper() throws Exception {
        modelChecked(FactoryConfig.TimekeeperMode.OFF, 0L, PLAIN);
    }

    @Test
    void modelCheckedWithTimekeeper() throws Exception {
        // reads use the cached tick, which may lag under load: 3 s of slack for "certainly gone"
        modelChecked(FactoryConfig.TimekeeperMode.THREAD, Duration.ofSeconds(3).toNanos(), PLAIN);
    }

    @Test
    void modelCheckedWithCollidingKeysInTreeBins() throws Exception {
        modelChecked(FactoryConfig.TimekeeperMode.OFF, 0L, COLLIDING);
    }

    @Test
    void modelCheckedWithEightExpiryShardsAndTimekeeper() throws Exception {
        modelChecked(FactoryConfig.TimekeeperMode.THREAD, Duration.ofSeconds(3).toNanos(), EIGHT_SHARDS);
    }

    void modelChecked(FactoryConfig.TimekeeperMode mode, long lag, Variant v) throws Exception {
        var end = System.nanoTime() + Duration.ofSeconds(SECONDS).toNanos();
        var round = 0;
        long totalOps = 0;
        while (System.nanoTime() < end || round == 0) {
            totalOps += modelRound(mode, lag, round++, Math.min(Duration.ofSeconds(4).toNanos(),
                Math.max(Duration.ofSeconds(1).toNanos(), end - System.nanoTime())), v);
        }
        System.out.printf("modelChecked(%s, %s): %d rounds, %,d checked ops%n", mode, v.name(), round, totalOps);
    }

    /** One round on a fresh cache (initial capacity 16, so it resizes while loaded). */
    long modelRound(FactoryConfig.TimekeeperMode mode, long lag, int round, long nanos, Variant variant)
            throws Exception {
        var err = new Errors();
        try (var f = CacheFactory.create(FactoryConfig.builder().name("stress-" + round)
                .timekeeper(mode).eventQueueCapacity(EVENT_QUEUE).eventThreads(EVENT_THREADS).build())) {
            Cache<Integer, Integer> c = f.getCache("c", CacheConfig.<Integer, Integer>builder()
                .defaultTtl(Duration.ofNanos(DEFAULT_TTL)).initialCapacity(16)
                .expiryShards(variant.shards()).build());
            var underLock = new EventShadow("underLock", true);
            var async = new EventShadow("async", true);
            var afterLock = new EventShadow("afterLock", false);   // no cross-thread per-key order
            c.addMapListener(underLock, false, Delivery.SYNC_UNDER_LOCK);
            c.addMapListener(async, false, Delivery.ASYNC);
            c.addMapListener(afterLock, false, Delivery.SYNC_AFTER_LOCK);

            var stop = new AtomicBoolean();
            List<Owner> owners = new ArrayList<>();
            List<Thread> threads = new ArrayList<>();
            var sharedOps = new LongAdder();
            var ownerCount = Math.max(2, THREADS * 3 / 4);
            for (var i = 0; i < THREADS; i++) {
                var seed = System.nanoTime() ^ ((long) round << 32) ^ i;
                Runnable w;
                if (i < ownerCount) { var o = new Owner(c, i, lag, stop, err, seed, variant.keyOf()); owners.add(o); w = o; }
                else w = sharedWriter(c, stop, err, seed, sharedOps);
                var t = new Thread(w, "stress-" + i);
                threads.add(t);
                t.start();
            }
            Thread.sleep(nanos / 1_000_000);
            stop.set(true);
            for (var t : threads) t.join();
            err.assertNone(mode + " round " + round + " (during)");

            // quiesce: let every timed entry expire, remove it, deliver all events
            Thread.sleep(Duration.ofMillis(1500).toMillis() + 2 * TICK / 1_000_000 + 100);
            while (c.expireNow() > 0) { }
            assertTrue(f.flushEvents(Duration.ofSeconds(30)), "async events flushed");

            Map<Integer, Integer> actual = new HashMap<>(c);
            // models: only never-expiring entries remain
            for (var o : owners)
                for (var i = 0; i < OWNED_KEYS; i++) {
                    var k = o.key(i);
                    var m = o.model.get(k);
                    Integer expect = (m != null && m.ttl < 0) ? m.v : null;
                    if (!java.util.Objects.equals(expect, actual.get(k)))
                        err.add("final " + k + ": expected " + expect + ", got " + actual.get(k) + " (model " + m + ")");
                }
            err.assertNone(mode + " round " + round + " (final state)");

            assertEquals(List.of(), underLock.errorsOutsideGaps(), "under-lock event transitions");
            assertEquals(actual, underLock.shadow, "under-lock shadow equals the map");
            assertAsyncShadow(async, underLock, actual, c);
            assertEquals(underLock.events.sum(), afterLock.events.sum(), "same events, after-lock");
            assertEquals(underLock.expired.sum(), c.expiryStats().expiredCount(), "EXPIRED deletes = expiredCount");

            var ops = sharedOps.sum();
            for (var o : owners) ops += o.ops;
            return ops;
        }
    }

    /**
     * clear() (with per-entry events) racing writers: the ordered shadows must
     * still replay exactly, and match the map at the end.
     */
    @Test
    void clearRacingWritersKeepsEventsConsistent() throws Exception {
        var err = new Errors();
        try (var f = CacheFactory.create(FactoryConfig.builder().name("stress-clear")
                .eventQueueCapacity(EVENT_QUEUE).eventThreads(EVENT_THREADS).build())) {
            Cache<Integer, Integer> c = f.getCache("c", CacheConfig.<Integer, Integer>builder()
                .defaultTtl(Duration.ofNanos(DEFAULT_TTL)).clearEvents(ClearEvents.PER_ENTRY).build());
            var underLock = new EventShadow("underLock", true);
            var async = new EventShadow("async", true);
            c.addMapListener(underLock, false, Delivery.SYNC_UNDER_LOCK);
            c.addMapListener(async, false, Delivery.ASYNC);
            var stop = new AtomicBoolean();
            var ops = new LongAdder();
            var clears = new AtomicLong();
            List<Thread> threads = new ArrayList<>();
            for (var i = 0; i < THREADS - 1; i++)
                threads.add(new Thread(sharedWriter(c, stop, err, System.nanoTime() + i, ops)));
            threads.add(new Thread(() -> {
                while (!stop.get()) {
                    c.clear();
                    clears.incrementAndGet();
                    try { Thread.sleep(2); } catch (InterruptedException e) { return; }
                }
            }));
            threads.forEach(Thread::start);
            Thread.sleep(Duration.ofSeconds(SECONDS).toMillis());
            stop.set(true);
            for (var t : threads) t.join();
            err.assertNone("clear race");
            Thread.sleep(1500 + 2 * TICK / 1_000_000 + 100);
            while (c.expireNow() > 0) { }
            assertTrue(f.flushEvents(Duration.ofSeconds(30)));
            Map<Integer, Integer> actual = new HashMap<>(c);
            assertEquals(List.of(), underLock.errorsOutsideGaps());
            assertEquals(actual, underLock.shadow);
            assertAsyncShadow(async, underLock, actual, c);
            System.out.printf("clearRacingWriters: %,d ops, %,d clears, %,d async events rejected%n",
                ops.sum(), clears.get(), async.rejected.sum());
        }
    }

    /**
     * What ASYNC delivery guarantees (decision D8): every event is either
     * delivered, in per-key order, or rejected and reported through
     * rejectItem. Keys with a rejected event have a known gap and are left
     * out; every other key must replay exactly. Rejections are rare with
     * the sized event threads, but possible in long runs.
     */
    static void assertAsyncShadow(EventShadow async, EventShadow underLock, Map<Integer, Integer> actual,
                                  Cache<Integer, Integer> c) {
        assertEquals(underLock.events.sum(), async.events.sum() + async.rejected.sum(),
            "every event delivered or rejected");
        assertEquals(async.rejected.sum(), c.stats().rejectedEvents(), "every rejection reported once");
        assertTrue(async.rejected.sum() == 0 || !async.gapped.isEmpty(), "rejections name their keys");
        assertEquals(List.of(), async.errorsOutsideGaps(), "async event transitions (keys without a rejection)");
        assertEquals(async.outsideGaps(actual), async.outsideGaps(async.shadow),
            "async shadow equals the map (keys without a rejection)");
    }

    /**
     * The leak found by the long benchmark run: put+remove churn with a long
     * TTL, from every thread at full speed. Neither the expiry index (index
     * compaction, design §9.4) nor the intake (back-pressure, §9.5) may grow
     * with the number of removals; both must stay within a constant of the
     * live entry count however fast the writers run.
     */
    @Test
    void removeChurnWithLongTtlKeepsTheIndexBounded() throws Exception {
        var m = new ObservableConcurrentHashMap<Integer, Integer>(16, Duration.ofHours(1));
        var live = 10_000;
        for (var i = 0; i < live; i++) m.put(i, i);
        var stop = new AtomicBoolean();
        var failure = new AtomicReference<Throwable>();
        var ops = new LongAdder();
        List<Thread> threads = new ArrayList<>();
        for (var t = 0; t < THREADS; t++) {
            final var seed = System.nanoTime() + t;
            threads.add(new Thread(() -> {
                try {
                    var r = new SplittableRandom(seed);
                    long n = 0;
                    while (!stop.get()) {
                        Integer k = live + r.nextInt(1 << 20);
                        m.put(k, k);
                        m.remove(k);
                        if ((++n & 1023) == 0) ops.add(1024);
                    }
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                    stop.set(true);
                }
            }));
        }
        threads.forEach(Thread::start);
        // Without compaction the index grows with removals x TTL; with a sweep that cannot keep up
        // it grows with the removal rate; without back-pressure the intake does. Both must stay
        // within a constant of the live count: sweeps start at 2 x live + slack and outpace the
        // inflow 2:1, and each intake stripe is drained once it holds INTAKE_BACKLOG nodes.
        var indexBound = 4L * (2L * live + 2L * ObservableConcurrentHashMap.WHEEL_SLOTS);
        var intakeBound = 4L * 64 * ObservableConcurrentHashMap.INTAKE_BACKLOG;
        var trace = Boolean.getBoolean("stress.trace");
        long samples = Math.max(6, SECONDS * 2), maxIndexed = 0, maxIntake = 0, prevOps = 0;
        for (var s = 0; s < samples && !stop.get(); s++) {
            Thread.sleep(500);
            var st = m.indexStats();
            var now = ops.sum();
            maxIndexed = Math.max(maxIndexed, st[0]);
            maxIntake = Math.max(maxIntake, st[2]);
            if (trace)
                System.out.printf("s=%d index=%,d intake=%,d sweeps=%d put+remove=%,d%n",
                                  s, st[0], st[2], st[1], now - prevOps);
            prevOps = now;
            if (st[0] > indexBound || st[2] > intakeBound) {
                stop.set(true);
                for (var t : threads) t.join();
                fail("sample " + s + ": index " + st[0] + " (bound " + indexBound + "), intake "
                     + st[2] + " (bound " + intakeBound + ")");
            }
        }
        stop.set(true);
        for (var t : threads) t.join();
        if (failure.get() != null)
            throw new AssertionError("writer failed", failure.get());
        System.out.printf("removeChurn: %,d put+remove, index peak %,d (bound %,d), intake peak %,d (bound %,d)%n",
                          ops.sum(), maxIndexed, indexBound, maxIntake, intakeBound);
        m.expireNow();
        var after = m.indexStats()[0];
        // garbage below a slack per shard may stay until it grows (sweeps stay O(1) amortized)
        assertTrue(after <= 2L * m.size() + (ObservableConcurrentHashMap.WHEEL_SLOTS + 4096L) * Math.max(1, m.expiryShardsInUse()),
            "index after a full drain: " + after + " for " + m.size() + " entries");
        assertEquals(live, m.size());
    }
}
