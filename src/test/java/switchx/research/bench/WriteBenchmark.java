package switchx.research.bench;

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
 * Write paths on a steady-state map (size stays ~constant, so no resizing).
 *
 * <ul>
 *   <li>{@code putRemove*} - each op removes a key then re-inserts it. Both change the size,
 *       so they go through {@code addCount}, i.e. baseCount CAS / CounterCells / the
 *       ThreadLocalRandom probe - the code the modified copy re-implements via SharedSecrets.
 *       With many threads this is where CounterCell padding (@Contended) matters.</li>
 *   <li>{@code putOverwriteConcurrent} - replaces the value of an existing key: bin lock, no size change.</li>
 *   <li>{@code putIfAbsentHitConcurrent} - key already present: lock-free fast path.</li>
 * </ul>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
public class WriteBenchmark {

    @Param({Maps.JDK, Maps.SWITCHX, Maps.CAFFEINE, Maps.COHERENCE})
    public String impl;

    @Param({"1000", "1000000"})
    public int size;

    ConcurrentMap<Integer, Integer> map;
    Integer[] keys;

    @Setup
    public void setup() {
        map = Maps.create(impl);
        Maps.checkImpl(map, impl);
        keys = Maps.keys(size, 0);
        Maps.fill(map, keys);
    }

    @State(Scope.Thread)
    public static class Cursor {
        static final int LEN = 1 << 16;
        static final int MASK = LEN - 1;
        int[] idx;
        int i;

        @Setup
        public void setup(WriteBenchmark b) {
            idx = Maps.randomIndices(b.size, LEN, System.identityHashCode(this));
        }

        int next() {
            return idx[i++ & MASK];
        }
    }

    private Integer removeThenPut(Cursor c) {
        Integer k = keys[c.next()];
        map.remove(k);
        return map.put(k, k);
    }

    @Benchmark
    @Threads(1)
    public Integer putRemove(Cursor c) {
        return removeThenPut(c);
    }

    @Benchmark
    @Threads(Threads.MAX)
    public Integer putRemoveConcurrent(Cursor c) {
        return removeThenPut(c);
    }

    @Benchmark
    @Threads(Threads.MAX)
    public Integer putOverwriteConcurrent(Cursor c) {
        Integer k = keys[c.next()];
        return map.put(k, k);
    }

    @Benchmark
    @Threads(Threads.MAX)
    public Integer putIfAbsentHitConcurrent(Cursor c) {
        Integer k = keys[c.next()];
        return map.putIfAbsent(k, k);
    }
}
