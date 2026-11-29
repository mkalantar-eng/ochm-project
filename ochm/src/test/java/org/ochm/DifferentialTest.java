package org.ochm;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.junit.jupiter.api.Test;

/**
 * Random single-threaded operation sequences applied to the fork and to
 * java.util.concurrent.ConcurrentHashMap must give identical results
 * without TTLs, with a long default TTL, and with mixed never-expiring
 * entries (design §16).
 * Keys collide on purpose so chains, tree bins and resizes all occur.
 */
class DifferentialTest {

    record Key(int id) implements Comparable<Key> {
        @Override public int hashCode() { return id % 97; }      // heavy collisions -> tree bins
        @Override public int compareTo(Key o) { return Integer.compare(id, o.id); }
    }

    @Test void plainMap()          { sameResultsAsJdkMap("plain"); }
    @Test void longDefaultTtl()    { sameResultsAsJdkMap("longTtl"); }
    @Test void mixedNeverEntries() { sameResultsAsJdkMap("mixedNever"); }

    void sameResultsAsJdkMap(String mode) {
        ExpiringMap<Key,Integer> fork = switch (mode) {
            case "plain" -> new ObservableConcurrentHashMap<>();
            default -> new ObservableConcurrentHashMap<>(4, Duration.ofDays(365));
        };
        ConcurrentMap<Key,Integer> jdk = new ConcurrentHashMap<>();
        var r = new Random(mode.hashCode());
        for (var step = 0; step < 300_000; step++) {
            var k = new Key(r.nextInt(4000));
            var v = r.nextInt(5);
            Object a, b;
            switch (r.nextInt(12)) {
                case 0 -> { a = fork.put(k, v); b = jdk.put(k, v); }
                case 1 -> { a = fork.putIfAbsent(k, v); b = jdk.putIfAbsent(k, v); }
                case 2 -> { a = fork.remove(k); b = jdk.remove(k); }
                case 3 -> { a = fork.remove(k, v); b = jdk.remove(k, v); }
                case 4 -> { a = fork.replace(k, v); b = jdk.replace(k, v); }
                case 5 -> { a = fork.replace(k, v, v + 1); b = jdk.replace(k, v, v + 1); }
                case 6 -> { a = fork.computeIfAbsent(k, x -> v == 0 ? null : v);
                            b = jdk.computeIfAbsent(k, x -> v == 0 ? null : v); }
                case 7 -> { a = fork.computeIfPresent(k, (x, o) -> o + v == 3 ? null : o + v);
                            b = jdk.computeIfPresent(k, (x, o) -> o + v == 3 ? null : o + v); }
                case 8 -> { a = fork.compute(k, (x, o) -> o == null ? Integer.valueOf(v) : (o == v ? null : Integer.valueOf(o + 1)));
                            b = jdk.compute(k, (x, o) -> o == null ? Integer.valueOf(v) : (o == v ? null : Integer.valueOf(o + 1))); }
                case 9 -> { a = fork.merge(k, v, (o, n) -> o + n > 6 ? null : o + n);
                            b = jdk.merge(k, v, (o, n) -> o + n > 6 ? null : o + n); }
                case 10 -> {
                    if (mode.equals("mixedNever") && v == 0)
                        a = fork.put(k, v, ExpiringMap.EXPIRY_NEVER);
                    else
                        a = fork.put(k, v);
                    b = jdk.put(k, v);
                }
                default -> { a = fork.get(k); b = jdk.get(k); }
            }
            assertEquals(b, a, () -> "step result differs, mode " + mode);
            if (step % 50_000 == 0) {
                assertEquals(jdk.size(), fork.size());
                assertEquals(new HashMap<>(jdk), new HashMap<>(fork));
            }
        }
        assertEquals(jdk.size(), fork.size());
        Map<Key,Integer> expected = new HashMap<>(jdk);
        assertEquals(expected, new HashMap<>(fork));
        assertEquals(expected.hashCode(), fork.hashCode());
        assertEquals(0, fork.expiryStats().expiredCount());
    }
}
