package org.ochm.bench;

import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;

/**
 * Lock-free read path: get / containsKey for present and absent keys,
 * single-threaded and with all cores reading the same map.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
public class ReadBenchmark {

    @Param({Maps.JDK, Maps.OCHM, Maps.OCHM_TTL, Maps.OCHM_CACHE, Maps.CAFFEINE, Maps.COHERENCE})
    public String impl;

    @Param({"1000", "1000000"})
    public int size;

    ConcurrentMap<Integer, Integer> map;
    Integer[] present;
    Integer[] absent;

    @Setup
    public void setup() {
        map = Maps.create(impl);
        Maps.checkImpl(map, impl);
        present = Maps.keys(size, 0);
        absent = Maps.keys(size, size);   // disjoint from present
        Maps.fill(map, present);
    }

    /** Per-thread random cursor, so threads do not walk the keys in lockstep. */
    @State(Scope.Thread)
    public static class Cursor {
        static final int LEN = 1 << 16;
        static final int MASK = LEN - 1;
        int[] idx;
        int i;

        @Setup
        public void setup(ReadBenchmark b) {
            idx = Maps.randomIndices(b.size, LEN, System.identityHashCode(this));
        }

        int next() {
            return idx[i++ & MASK];
        }
    }

    @Benchmark
    @Threads(1)
    public Integer getHit(Cursor c) {
        return map.get(present[c.next()]);
    }

    @Benchmark
    @Threads(1)
    public Integer getMiss(Cursor c) {
        return map.get(absent[c.next()]);
    }

    @Benchmark
    @Threads(1)
    public boolean containsKey(Cursor c) {
        return map.containsKey(present[c.next()]);
    }

    @Benchmark
    @Threads(Threads.MAX)
    public Integer getHitConcurrent(Cursor c) {
        return map.get(present[c.next()]);
    }

    @Benchmark
    @Threads(Threads.MAX)
    public Integer getMissConcurrent(Cursor c) {
        return map.get(absent[c.next()]);
    }
}
