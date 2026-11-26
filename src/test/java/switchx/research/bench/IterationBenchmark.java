package switchx.research.bench;

import java.util.Map;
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
 * Whole-map traversals: iterators, forEach, size(), and the CHM-specific parallel
 * bulk operations (ForkJoin / CountedCompleter based).
 *
 * <p>The bulk operations are not on the ConcurrentMap interface, so both concrete types are
 * held and selected by a boolean that is constant for the whole fork (perfectly predicted).
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Threads(1)
public class IterationBenchmark {

    @Param({Maps.JDK, Maps.SWITCHX})
    public String impl;

    @Param({"1000", "1000000"})
    public int size;

    boolean isJdk;
    java.util.concurrent.ConcurrentHashMap<Integer, Integer> jdkMap;
    switchx.research.ObservableConcurrentHashMap<Integer, Integer> swMap;
    Map<Integer, Integer> map;

    @Setup
    public void setup() {
        isJdk = Maps.JDK.equals(impl);
        Integer[] keys = Maps.keys(size, 0);
        if (isJdk) {
            jdkMap = new java.util.concurrent.ConcurrentHashMap<>();
            map = jdkMap;
        } else {
            swMap = new switchx.research.ObservableConcurrentHashMap<>();
            map = swMap;
        }
        Maps.checkImpl(map, impl);
        for (Integer k : keys) {
            map.put(k, k);
        }
    }

    @Benchmark
    public long iterateEntrySet() {
        long sum = 0;
        for (Map.Entry<Integer, Integer> e : map.entrySet()) {
            sum += e.getKey() + e.getValue();
        }
        return sum;
    }

    @Benchmark
    public long iterateValues() {
        long sum = 0;
        for (Integer v : map.values()) {
            sum += v;
        }
        return sum;
    }

    @Benchmark
    public long forEachBiConsumer() {
        long[] sum = new long[1];
        map.forEach((k, v) -> sum[0] += v);
        return sum[0];
    }

    @Benchmark
    public int size() {
        return map.size();
    }

    /** Sequential bulk reduce (parallelismThreshold = Long.MAX_VALUE). */
    @Benchmark
    public long reduceValuesSequential() {
        return isJdk
                ? jdkMap.reduceValuesToLong(Long.MAX_VALUE, Integer::longValue, 0L, Long::sum)
                : swMap.reduceValuesToLong(Long.MAX_VALUE, Integer::longValue, 0L, Long::sum);
    }

    /** Parallel bulk reduce on the common ForkJoinPool (parallelismThreshold = 1). */
    @Benchmark
    public long reduceValuesParallel() {
        return isJdk
                ? jdkMap.reduceValuesToLong(1, Integer::longValue, 0L, Long::sum)
                : swMap.reduceValuesToLong(1, Integer::longValue, 0L, Long::sum);
    }
}
