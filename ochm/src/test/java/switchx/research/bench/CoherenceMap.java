package switchx.research.bench;

import java.util.AbstractMap;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BiFunction;
import java.util.function.Function;

import com.tangosol.net.cache.LocalCache;

/**
 * Coherence CE 26.1 {@code LocalCache} (no size limit, no expiry) behind the
 * {@link ConcurrentMap} interface the standard benchmarks use. {@code LocalCache}
 * is a plain {@code Map} (it extends {@code SafeHashMap}), but its
 * {@code putIfAbsent}, {@code replace}, {@code compute*} and {@code merge}
 * are atomic ({@code synchronized} on the cache), so every method only forwards.
 */
final class CoherenceMap extends AbstractMap<Integer,Integer> implements ConcurrentMap<Integer,Integer> {

    @SuppressWarnings("rawtypes")
    final LocalCache c;

    CoherenceMap() {
        c = new LocalCache(LocalCache.DEFAULT_UNITS, 0);   // unlimited units, no default expiry
    }

    @Override public Integer get(Object k) { return (Integer) c.get(k); }
    @Override public boolean containsKey(Object k) { return c.containsKey(k); }
    @SuppressWarnings("unchecked")
    @Override public Integer put(Integer k, Integer v) { return (Integer) c.put(k, v); }
    @Override public Integer remove(Object k) { return (Integer) c.remove(k); }
    @Override public int size() { return c.size(); }
    @Override public boolean isEmpty() { return c.isEmpty(); }
    @Override public void clear() { c.clear(); }
    @SuppressWarnings("unchecked")
    @Override public Set<Entry<Integer,Integer>> entrySet() { return c.entrySet(); }
    @SuppressWarnings("unchecked")
    @Override public Integer putIfAbsent(Integer k, Integer v) { return (Integer) c.putIfAbsent(k, v); }
    @Override public boolean remove(Object k, Object v) { return c.remove(k, v); }
    @SuppressWarnings("unchecked")
    @Override public boolean replace(Integer k, Integer o, Integer n) { return c.replace(k, o, n); }
    @SuppressWarnings("unchecked")
    @Override public Integer replace(Integer k, Integer v) { return (Integer) c.replace(k, v); }
    @SuppressWarnings("unchecked")
    @Override public Integer computeIfAbsent(Integer k, Function<? super Integer, ? extends Integer> f) {
        return (Integer) c.computeIfAbsent(k, f);
    }
    @SuppressWarnings("unchecked")
    @Override public Integer computeIfPresent(Integer k,
            BiFunction<? super Integer, ? super Integer, ? extends Integer> f) {
        return (Integer) c.computeIfPresent(k, f);
    }
    @SuppressWarnings("unchecked")
    @Override public Integer compute(Integer k, BiFunction<? super Integer, ? super Integer, ? extends Integer> f) {
        return (Integer) c.compute(k, f);
    }
    @SuppressWarnings("unchecked")
    @Override public Integer merge(Integer k, Integer v,
            BiFunction<? super Integer, ? super Integer, ? extends Integer> f) {
        return (Integer) c.merge(k, v, f);
    }
}
