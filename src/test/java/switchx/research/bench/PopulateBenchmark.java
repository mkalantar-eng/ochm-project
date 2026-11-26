package switchx.research.bench;

import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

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
 * Building a map from empty: time to insert {@code size} entries.
 *
 * <ul>
 *   <li>{@code populate} - default capacity, so the table resizes repeatedly (transfer()).</li>
 *   <li>{@code populatePresized} - capacity given up front, no resizes.</li>
 *   <li>{@code populateParallel} - all common-pool threads insert into one map: concurrent
 *       resizing (helpTransfer) and size-counter contention.</li>
 * </ul>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Threads(1)
public class PopulateBenchmark {

    @Param({Maps.JDK, Maps.SWITCHX, Maps.CAFFEINE, Maps.COHERENCE})
    public String impl;

    @Param({"10000", "1000000"})
    public int size;

    Integer[] keys;

    @Setup
    public void setup() {
        keys = Maps.keys(size, 0);
        Maps.checkImpl(Maps.create(impl), impl);
    }

    @Benchmark
    public ConcurrentMap<Integer, Integer> populate() {
        ConcurrentMap<Integer, Integer> map = Maps.create(impl);
        for (Integer k : keys) {
            map.put(k, k);
        }
        return map;
    }

    @Benchmark
    public ConcurrentMap<Integer, Integer> populatePresized() {
        ConcurrentMap<Integer, Integer> map = Maps.create(impl, size);
        for (Integer k : keys) {
            map.put(k, k);
        }
        return map;
    }

    @Benchmark
    public ConcurrentMap<Integer, Integer> populateParallel() {
        ConcurrentMap<Integer, Integer> map = Maps.create(impl);
        Integer[] ks = keys;
        IntStream.range(0, ks.length).parallel().forEach(i -> map.put(ks[i], ks[i]));
        return map;
    }
}
