package switchx.research.bench;

import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;

/**
 * Write cost with one cheap listener (it increments a LongAdder), no TTL.
 * Modes, by where the listener runs:
 * <ul>
 *   <li>{@code none}: no listener (each implementation's baseline)</li>
 *   <li>{@code sync}: on the writer, after the write's lock (ours: mode B;
 *       Caffeine: removalListener with a same-thread executor)</li>
 *   <li>{@code underLock}: on the writer, holding the lock (ours: mode A, the bin
 *       lock; Coherence LocalCache: its only mode, holding the cache monitor)</li>
 *   <li>{@code async}: on another thread (ours: mode D on the factory's
 *       dispatchers; Caffeine: removalListener on ForkJoinPool.commonPool)</li>
 * </ul>
 * Caffeine reports removals and replacements only, never inserts:
 * putRemove gives it 1 event per operation (ours and Coherence: 2), and putUpdate
 * 1 (REPLACED) like the others.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class CacheListenerBenchmark {

    @Param({"ocm:none", "ocm:sync", "ocm:underLock", "ocmCache:async",
            "caffeine:none", "caffeine:sync", "caffeine:async",
            "coherence:none", "coherence:underLock"})
    public String variant;

    @Param("10000")
    public int size;

    static final int IDX = 1 << 14;

    final LongAdder events = new LongAdder();
    CacheAdapters.TtlCache cache;
    Integer[] keys;

    @Setup(Level.Trial)
    public void setup() {
        cache = CacheAdapters.forListener(variant, size * 2, events);
        keys = new Integer[size * 2];
        for (int i = 0; i < keys.length; i++)
            keys[i] = i + 1_000_000;
        for (int i = 0; i < size; i++)
            cache.put(keys[i], keys[i]);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        cache.close();
        String r = cache.eventReport();
        if (!r.isEmpty())
            System.out.println("[" + variant + "] " + r);
    }

    @State(Scope.Thread)
    public static class Cursor {
        int[] idx;
        int i;

        @Setup(Level.Trial)
        public void setup(CacheListenerBenchmark b) {
            SplittableRandom r = new SplittableRandom(Thread.currentThread().threadId() * 31 + 7);
            idx = new int[IDX];
            for (int j = 0; j < IDX; j++)
                idx[j] = r.nextInt(b.size);
        }

        int next() { return idx[i++ & (IDX - 1)]; }
    }

    /** Insert + delete of an absent key: two events (Caffeine: one). */
    @Benchmark
    public void putRemove(Cursor c) {
        Integer k = keys[size + c.next()];
        cache.put(k, k);
        cache.remove(k);
    }

    @Benchmark
    @Threads(4)
    public void putRemove_4t(Cursor c) {
        Integer k = keys[size + c.next()];
        cache.put(k, k);
        cache.remove(k);
    }

    /**
     * Update of a present key: one event. The value is a fresh object each time:
     * Caffeine does not report a replacement by the identical value object.
     */
    @Benchmark
    @Threads(4)
    public void putUpdate_4t(Cursor c) {
        Integer k = keys[c.next()];
        cache.put(k, Integer.valueOf(c.i + 2_000_000));   // > 127: a new Integer
    }
}
