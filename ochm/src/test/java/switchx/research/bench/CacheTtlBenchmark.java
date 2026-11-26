package switchx.research.bench;

import java.time.Duration;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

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
 * Cost of TTL support on reads and writes (no entry expires during a run:
 * TTLs are 1-2 hours). Compares the jdk baseline, our map (standalone and
 * factory cache), Caffeine and Coherence's LocalCache, each with no TTL, a
 * default TTL (expire-after-write) and per-entry TTLs.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class CacheTtlBenchmark {

    @Param({"jdk:none",
            "ocm:none", "ocm:default", "ocm:perEntry",
            "ocmCache:none", "ocmCache:default", "ocmCache:perEntry",
            "caffeine:none", "caffeine:default", "caffeine:perEntry",
            "coherence:none", "coherence:default", "coherence:perEntry"})
    public String variant;

    @Param("10000")
    public int size;

    static final Duration BASE_TTL = Duration.ofHours(1);
    static final int IDX = 1 << 14;

    CacheAdapters.TtlCache cache;
    boolean perEntry;
    /** keys[0..size) are present; keys[size..2 size) are used for insert+remove. */
    Integer[] keys;

    @Setup(Level.Trial)
    public void setup() {
        cache = CacheAdapters.forTtl(variant, size * 2, BASE_TTL);
        perEntry = CacheAdapters.mode(variant).equals("perEntry");
        keys = new Integer[size * 2];
        for (int i = 0; i < keys.length; i++)
            keys[i] = i + 1_000_000;          // outside the Integer cache, like real keys
        for (int i = 0; i < size; i++)
            write(keys[i], i);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        cache.close();
    }

    void write(Integer k, int i) {
        if (perEntry)
            cache.putTtl(k, k, i);
        else
            cache.put(k, k);
    }

    /** Per-thread random key indexes in [0, size). */
    @State(Scope.Thread)
    public static class Cursor {
        int[] idx;
        int i;

        @Setup(Level.Trial)
        public void setup(CacheTtlBenchmark b) {
            SplittableRandom r = new SplittableRandom(Thread.currentThread().threadId() * 31 + 7);
            idx = new int[IDX];
            for (int j = 0; j < IDX; j++)
                idx[j] = r.nextInt(b.size);
        }

        int next() { return idx[i++ & (IDX - 1)]; }
    }

    @Benchmark
    public Integer getHit(Cursor c) {
        return cache.get(keys[c.next()]);
    }

    @Benchmark
    @Threads(4)
    public Integer getHit_4t(Cursor c) {
        return cache.get(keys[c.next()]);
    }

    @Benchmark
    public void putUpdate(Cursor c) {
        int i = c.next();
        write(keys[i], i);
    }

    @Benchmark
    @Threads(4)
    public void putUpdate_4t(Cursor c) {
        int i = c.next();
        write(keys[i], i);
    }

    @Benchmark
    public void putRemove(Cursor c) {
        int i = c.next();
        Integer k = keys[size + i];
        write(k, i);
        cache.remove(k);
    }

    /** 90% reads, 10% updates. */
    @Benchmark
    @Threads(4)
    public Integer mixed90_10_4t(Cursor c) {
        int i = c.next();
        if (c.i % 10 == 0) {
            write(keys[i], i);
            return null;
        }
        return cache.get(keys[i]);
    }
}
