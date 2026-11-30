package org.ochm;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The expiry index is split into shards: writers file into and drain their
 * own shard, so several threads do it in parallel. These tests force 4
 * shards (whatever the machine) and attack the cross-shard paths: work
 * left in a shard nobody writes to any more, listeners calling back into
 * maps during drains, and drains of two maps calling each other.
 */
class ShardTest {

    static final Duration NEVER = ExpiringMap.EXPIRY_NEVER;
    final ManualTicker ticker = new ManualTicker();

    ObservableConcurrentHashMap<Integer,Integer> map(Duration ttl, int shards) {
        var m = new ObservableConcurrentHashMap<Integer,Integer>(16, ttl, ticker);
        m.expiryShards = shards;            // before the first TTL write creates the index
        return m;
    }

    /** Runs body on n threads, each with its own probe (so their own shard). */
    static void onThreads(int n, java.util.function.IntConsumer body) throws InterruptedException {
        var ts = new ArrayList<Thread>();
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        for (var t = 0; t < n; t++) {
            var id = t;
            ts.add(Thread.ofPlatform().start(() -> {
                try { body.accept(id); } catch (Throwable e) { failure.compareAndSet(null, e); }
            }));
        }
        for (var t : ts) t.join();
        if (failure.get() != null)
            throw new AssertionError("a thread failed", failure.get());
    }

    @Test
    @Timeout(60)
    void eightWritersUseSeveralShardsAndEveryEntryExpiresExactlyOnce() throws Exception {
        var m = map(Duration.ofSeconds(1), 4);
        var expiredEvents = new LongAdder();
        var perKey = new ConcurrentHashMap<Integer,Integer>();
        m.addMapListener(new MapListener<>() {
            public void entryDeleted(MapEvent<Integer,Integer> e) {
                if (e.isExpired()) {
                    expiredEvents.increment();
                    perKey.merge(e.getKey(), 1, Integer::sum);
                }
            }
        }, false, Delivery.SYNC_AFTER_LOCK);
        onThreads(8, t -> {
            for (var i = 0; i < 50_000; i++)
                m.put(t * 1_000_000 + i, i);
        });
        assertTrue(m.expiryShardsInUse() > 1, "8 writers used " + m.expiryShardsInUse() + " shard(s)");
        assertEquals(400_000, m.size());
        ticker.advance(Duration.ofSeconds(3));
        onThreads(8, t -> {                  // writers drain in parallel (their own shards first)
            for (var i = 0; i < 2_000; i++)
                m.put(-1 - t * 10_000 - i, i, NEVER);
        });
        while (m.expireNow() > 0) { }
        assertEquals(16_000, m.size(), "only the never-expiring entries are left");
        assertEquals(400_000, m.expiryStats().expiredCount());
        assertEquals(400_000, expiredEvents.sum());
        assertEquals(400_000, perKey.size());
        assertTrue(perKey.values().stream().allMatch(c -> c == 1), "each entry expired exactly once");
        assertEquals(0, m.indexStats()[0], "nothing left in any shard");
    }

    @Test
    @Timeout(60)
    void aShardWhoseThreadsStoppedIsStillDrainedByOtherWriters() throws Exception {
        var m = map(Duration.ofSeconds(1), 4);
        onThreads(1, t -> {                  // this thread files 10,000 entries, then ends
            for (var i = 0; i < 10_000; i++)
                m.put(i, i);
        });
        ticker.advance(Duration.ofSeconds(3));
        // Other threads write: each write drains at most one shard (its own first),
        // so the abandoned shard must be reached within a few writes per tick.
        var writes = 0;
        while (m.expiryStats().expiredCount() < 10_000 && writes < 1000) {
            var k = 1_000_000 + writes++;
            onThreads(1, t -> m.put(k, 0, NEVER));
        }
        // each drain visits at most 1,024 nodes: about 10 drains for 10,000 entries, and
        // other writers reach this shard one write in four (the random scan): about 40
        assertTrue(writes <= 150, "the abandoned shard needed " + writes + " writes to be drained");
        assertEquals(10_000, m.expiryStats().expiredCount());
    }

    @Test
    @Timeout(120)
    void aBusyWritersOwnShardDoesNotStarveAnAbandonedOne() throws Exception {
        // Thread A fills its shard and ends. Thread B builds a large backlog in its own
        // shard, then keeps writing. If B always drained its own shard first, A's shard
        // would wait until B's backlog is gone (about 290 drains); it must not.
        for (var attempt = 0; attempt < 20; attempt++) {
            var m = map(Duration.ofSeconds(1), 4);
            onThreads(1, t -> {
                for (var i = 0; i < 10_000; i++)
                    m.put(i, i);                       // A's shard
            });
            var drained = new java.util.concurrent.atomic.AtomicReference<String>();
            var b = Thread.ofPlatform().start(() -> {
                for (var i = 0; i < 300_000; i++)
                    m.put(1_000_000 + i, i);           // B's shard
                if (m.expiryShardsInUse() < 2)
                    return;                            // same shard by chance: try again
                ticker.advance(Duration.ofSeconds(3));
                for (var w = 1; w <= 250; w++) {
                    m.put(-w, 0, NEVER);               // B's writes run maintenance
                    var aLeft = 0;
                    for (var i = 0; i < 10_000; i += 97)
                        if (m.findNode(i) != null)
                            aLeft++;
                    if (aLeft == 0) {
                        drained.set("after " + w + " writes, B's backlog left: "
                                    + (310_000 - m.expiryStats().expiredCount()));
                        return;
                    }
                }
                drained.set("never");
            });
            b.join();
            if (drained.get() == null)
                continue;                              // A and B shared a shard
            assertNotEquals("never", drained.get(), "the abandoned shard starved");
            var left = Long.parseLong(drained.get().replaceAll(".*left: ", ""));
            assertTrue(left > 0, "B's backlog was gone first, so the test proved nothing: " + drained.get());
            return;
        }
        fail("A and B always shared a shard");
    }

    @Test
    @Timeout(60)
    void expireNowFromAnExpiryListenerNeverWaitsForAnotherShard() throws Exception {
        var m = map(Duration.ofSeconds(1), 4);
        var calls = new AtomicInteger();
        m.addMapListener(new MapListener<>() {
            public void entryDeleted(MapEvent<Integer,Integer> e) {
                calls.incrementAndGet();
                m.expireNow();               // inside a drain: must return, not wait
                m.nextExpiryDelay(TimeUnit.MILLISECONDS);
            }
        }, false, Delivery.SYNC_AFTER_LOCK);
        onThreads(8, t -> {
            for (var i = 0; i < 5_000; i++)
                m.put(t * 100_000 + i, i);
        });
        ticker.advance(Duration.ofSeconds(3));
        onThreads(8, t -> {                  // several drainers at once, each calling back
            for (var i = 0; i < 500; i++)
                m.put(-1 - t * 10_000 - i, i, NEVER);
        });
        while (m.expireNow() > 0) { }
        assertEquals(40_000, m.expiryStats().expiredCount());
        assertEquals(40_000, calls.get());
    }

    @Test
    @Timeout(60)
    void drainsOfTwoMapsCallingEachOtherNeverDeadlock() throws Exception {
        // X's expiry listener drains Y, Y's drains X, while two threads drain X and Y.
        // Waiting there could close a cycle (on one shard per map too): drains never wait.
        for (var shards : new int[] {1, 4}) {
            var x = map(Duration.ofSeconds(1), shards);
            var y = map(Duration.ofSeconds(1), shards);
            var inListener = new CountDownLatch(2);
            x.addMapListener(new MapListener<>() {
                public void entryDeleted(MapEvent<Integer,Integer> e) {
                    inListener.countDown();
                    y.expireNow();
                }
            }, false, Delivery.SYNC_AFTER_LOCK);
            y.addMapListener(new MapListener<>() {
                public void entryDeleted(MapEvent<Integer,Integer> e) {
                    inListener.countDown();
                    x.expireNow();
                }
            }, false, Delivery.SYNC_AFTER_LOCK);
            for (var i = 0; i < 20_000; i++) {
                x.put(i, i);
                y.put(i, i);
            }
            ticker.advance(Duration.ofSeconds(3));
            var tx = Thread.ofPlatform().start(x::expireNow);
            var ty = Thread.ofPlatform().start(y::expireNow);
            tx.join(20_000);
            ty.join(20_000);
            assertFalse(tx.isAlive() || ty.isAlive(), shards + " shard(s): drains of two maps deadlocked");
            while (x.expireNow() > 0 || y.expireNow() > 0) { }
            assertEquals(20_000, x.expiryStats().expiredCount(), shards + " shard(s)");
            assertEquals(20_000, y.expiryStats().expiredCount(), shards + " shard(s)");
        }
    }

    @Test
    void nextExpiryDelayIsTheEarliestOverAllShards() throws Exception {
        var m = map(NEVER, 4);
        onThreads(4, t -> m.put(t, t, Duration.ofSeconds(10 + 10 * t)));   // 10, 20, 30, 40 s
        var delay = m.nextExpiryDelay(TimeUnit.MILLISECONDS);
        assertTrue(delay > 0 && delay <= 10_000 + 269, "earliest is 10 s, rounded up to a tick: " + delay);
        ticker.advance(Duration.ofSeconds(11));
        assertEquals(0, m.nextExpiryDelay(TimeUnit.MILLISECONDS), "something is due");
        m.expireNow();
        delay = m.nextExpiryDelay(TimeUnit.MILLISECONDS);
        assertTrue(delay > 0 && delay <= 9_000 + 269, "next is 20 s (9 s from now): " + delay);
    }
}
