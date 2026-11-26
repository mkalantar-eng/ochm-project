package switchx.research.bench;

import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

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
 * compute-family operations, all threads hitting the same map.
 *
 * <ul>
 *   <li>{@code mergeHotKeys} - a few hot counters (word-count style): heavy bin-lock contention.</li>
 *   <li>{@code mergeSpread} - counters spread over many keys: little lock contention.</li>
 *   <li>{@code computeIfAbsentHit} - typical cache lookup, key present.</li>
 *   <li>{@code computeIfAbsentMissRemove} - insert via computeIfAbsent then remove (changes size -> addCount).</li>
 * </ul>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Threads(Threads.MAX)
public class ComputeBenchmark {

    static final int HOT_KEYS = 16;
    /** Number of pre-filled keys (also a param so all benchmarks share the same param keys). */
    @Param({"65536"})
    public int size;

    @Param({Maps.JDK, Maps.SWITCHX, Maps.CAFFEINE, Maps.COHERENCE})
    public String impl;

    ConcurrentMap<Integer, Integer> map;
    Integer[] keys;
    Integer[] missKeys;
    static final Function<Integer, Integer> IDENTITY = k -> k;

    @Setup
    public void setup() {
        map = Maps.create(impl);
        Maps.checkImpl(map, impl);
        keys = Maps.keys(size, 0);
        missKeys = Maps.keys(size, size);
        Maps.fill(map, keys);
    }

    @State(Scope.Thread)
    public static class Cursor {
        static final int LEN = 1 << 16;
        static final int MASK = LEN - 1;
        int[] idx;
        int i;

        @Setup
        public void setup(ComputeBenchmark b) {
            idx = Maps.randomIndices(b.size, LEN, System.identityHashCode(this));
        }

        int next() {
            return idx[i++ & MASK];
        }
    }

    @Benchmark
    public Integer mergeHotKeys(Cursor c) {
        return map.merge(keys[c.next() & (HOT_KEYS - 1)], 1, Integer::sum);
    }

    @Benchmark
    public Integer mergeSpread(Cursor c) {
        return map.merge(keys[c.next()], 1, Integer::sum);
    }

    @Benchmark
    public Integer computeIfAbsentHit(Cursor c) {
        return map.computeIfAbsent(keys[c.next()], IDENTITY);
    }

    @Benchmark
    public Integer computeIfAbsentMissRemove(Cursor c) {
        // Keys >= size are never pre-filled; each op adds then removes one.
        Integer k = missKeys[c.next()];
        map.computeIfAbsent(k, IDENTITY);
        return map.remove(k);
    }
}
