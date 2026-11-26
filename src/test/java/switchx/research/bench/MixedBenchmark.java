package switchx.research.bench;

import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;

/**
 * Realistic mixed workloads with readers and writers running at the same time on one map.
 * JMH reports throughput for the group as a whole and for each role (e.g. {@code readHeavy:get}).
 *
 * <ul>
 *   <li>{@code readHeavy} - 6 readers, 2 writers (put/remove).</li>
 *   <li>{@code writeHeavy} - 2 readers, 6 writers.</li>
 *   <li>{@code sizeWhileWriting} - 1 thread calling size() while 7 writers change it (CounterCell summing).</li>
 * </ul>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Group)
public class MixedBenchmark {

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
        public void setup(MixedBenchmark b) {
            idx = Maps.randomIndices(b.size, LEN, System.identityHashCode(this));
        }

        int next() {
            return idx[i++ & MASK];
        }
    }

    private Integer read(Cursor c) {
        return map.get(keys[c.next()]);
    }

    private Integer write(Cursor c) {
        Integer k = keys[c.next()];
        map.remove(k);
        return map.put(k, k);
    }

    @Benchmark @Group("readHeavy") @GroupThreads(6)
    public Integer readHeavyGet(Cursor c) { return read(c); }

    @Benchmark @Group("readHeavy") @GroupThreads(2)
    public Integer readHeavyPutRemove(Cursor c) { return write(c); }

    @Benchmark @Group("writeHeavy") @GroupThreads(2)
    public Integer writeHeavyGet(Cursor c) { return read(c); }

    @Benchmark @Group("writeHeavy") @GroupThreads(6)
    public Integer writeHeavyPutRemove(Cursor c) { return write(c); }

    @Benchmark @Group("sizeWhileWriting") @GroupThreads(1)
    public int sizeWhileWritingSize() { return map.size(); }

    @Benchmark @Group("sizeWhileWriting") @GroupThreads(7)
    public Integer sizeWhileWritingPutRemove(Cursor c) { return write(c); }
}
