package org.ochm.bench;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Expiry churn: writers insert fresh keys with a short TTL, so entries keep
 * expiring. Measures write throughput and whether the number of live entries
 * stays near the ideal {@code rate x TTL}; then, with writers stopped, whether
 * the cache cleans up while idle (no calls at all).
 *
 * <pre>
 *   CacheChurnRunner [--threads 4] [--ttl-ms 1000] [--warmup-s 5] [--measure-s 10] [--idle-s 3]
 *                    [--rate OPS_PER_S]     total insert rate, paced per thread; 0 = as fast as possible
 *                    [variant ...]          default: ocm:default ocmCache:default caffeine:default coherence:default
 * </pre>
 * Each variant runs in its own JVM (so JIT profiles are not shared).
 * Variants use "default" (expire-after-write) or "perEntry" TTLs.
 */
public final class CacheChurnRunner {

    static final String[] DEFAULT_VARIANTS = {
        "ocm:default", "ocmCache:default", "caffeine:default", "coherence:default",
        "ocm:perEntry", "ocmCache:perEntry", "caffeine:perEntry", "coherence:perEntry"};

    public static void main(String[] args) throws Exception {
        int threads = 4, ttlMs = 1000, warmupS = 5, measureS = 10, idleS = 3;
        long rate = 0;
        var child = false;
        List<String> variants = new ArrayList<>();
        for (var i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--threads" -> threads = Integer.parseInt(args[++i]);
                case "--ttl-ms" -> ttlMs = Integer.parseInt(args[++i]);
                case "--warmup-s" -> warmupS = Integer.parseInt(args[++i]);
                case "--measure-s" -> measureS = Integer.parseInt(args[++i]);
                case "--idle-s" -> idleS = Integer.parseInt(args[++i]);
                case "--rate" -> rate = Long.parseLong(args[++i]);
                case "--child" -> child = true;
                default -> variants.add(args[i]);
            }
        }
        if (variants.isEmpty())
            variants.addAll(Arrays.asList(DEFAULT_VARIANTS));
        if (child) {
            System.out.println(runOne(variants.get(0), threads, ttlMs, warmupS, measureS, idleS, rate));
            System.exit(0);
        }

        var header = String.format(Locale.ROOT, "%-20s %12s %12s %12s %10s %12s %12s",
            "variant", "Mops/s", "live mean", "live max", "max/ideal", "idle start", "idle end");
        System.out.println("==== Expiry churn: " + threads + " writer threads, "
            + (rate == 0 ? "unthrottled" : "paced to " + rate + " inserts/s") + ", TTL " + ttlMs + " ms, "
            + measureS + " s measured after " + warmupS + " s warm-up; idle " + idleS + " s (CPUs: "
            + Runtime.getRuntime().availableProcessors() + ") ====");
        System.out.println("ideal live = rate x mean TTL (perEntry TTLs span [TTL, 2 TTL), mean ~1.49 TTL);"
            + " max/ideal > 1 = expired entries kept beyond their TTL");
        System.out.println("(tick granularity alone allows ~1.3-1.5x for a 1 s TTL)");
        System.out.println("Legend: Mops/s HIGHER is better; live mean, live max, max/ideal LOWER is better;"
            + " idle end: 0 = cleaned up with no calls at all, otherwise LOWER is better");
        System.out.println(header);
        List<String> lines = new ArrayList<>();
        for (var v : variants) {
            var line = spawn(v, threads, ttlMs, warmupS, measureS, idleS, rate);
            System.out.println(line);
            lines.add(line);
        }
        var stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        var out = Path.of("target", "jmh-results", "churn-" + stamp + ".txt");
        Files.createDirectories(out.getParent());
        try (var w = new PrintWriter(Files.newBufferedWriter(out))) {
            w.println(header);
            lines.forEach(w::println);
        }
        System.out.println("Saved: " + out.toAbsolutePath());
    }

    private static String spawn(String v, int threads, int ttlMs, int warmupS, int measureS, int idleS, long rate)
            throws IOException, InterruptedException {
        List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        cmd.addAll(Arrays.asList(CompareRunner.EXPORTS));
        cmd.addAll(Arrays.asList(CompareRunner.HEAP));
        cmd.addAll(List.of("-cp", System.getProperty("java.class.path"), CacheChurnRunner.class.getName(),
            "--child", "--threads", "" + threads, "--ttl-ms", "" + ttlMs, "--warmup-s", "" + warmupS,
            "--measure-s", "" + measureS, "--idle-s", "" + idleS, "--rate", "" + rate, v));
        var p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        var last = "";
        for (var l : new String(p.getInputStream().readAllBytes()).split("\n"))
            if (l.startsWith(v + " ") || l.startsWith(String.format(Locale.ROOT, "%-20s", v)))
                last = l;
        var rc = p.waitFor();
        return rc == 0 && !last.isEmpty() ? last : String.format(Locale.ROOT, "%-20s FAILED (exit %d)", v, rc);
    }

    /** Per-thread op counter, published every 1024 ops; padded against false sharing. */
    static final class Counter {
        long p0, p1, p2, p3, p4, p5, p6;
        volatile long ops;
        long q0, q1, q2, q3, q4, q5, q6;
    }

    static String runOne(String variant, int threads, int ttlMs, int warmupS, int measureS, int idleS,
                         long rate)
            throws InterruptedException {
        var ttl = Duration.ofMillis(ttlMs);
        var cache = CacheAdapters.create(CacheAdapters.impl(variant),
            CacheAdapters.Ttl.of(CacheAdapters.mode(variant), ttl), "none", 1 << 16, null);
        var perEntry = CacheAdapters.mode(variant).equals("perEntry");
        var counters = new Counter[threads];
        var ws = new Thread[threads];
        var running = new java.util.concurrent.atomic.AtomicBoolean(true);
        for (var t = 0; t < threads; t++) {
            var c = counters[t] = new Counter();
            final int tid = t, n = threads;
            // paced mode: each thread inserts 1024 keys every batchNanos
            final long batchNanos = rate == 0 ? 0 : (long) (1024e9 * threads / rate);
            ws[t] = new Thread(() -> {
                long local = 0;
                var key = tid;
                var next = System.nanoTime();
                while (running.get()) {
                    if (batchNanos != 0) {
                        next += batchNanos;
                        long wait;
                        while ((wait = next - System.nanoTime()) > 0)
                            java.util.concurrent.locks.LockSupport.parkNanos(wait);
                    }
                    for (var j = 0; j < 1024; j++) {
                        Integer k = key;              // fresh boxed key each op (beyond the Integer cache)
                        key += n;
                        if (perEntry) cache.putTtl(k, k, (int) local + j);
                        else cache.put(k, k);
                    }
                    local += 1024;
                    c.ops = local;
                }
            }, "writer-" + t);
        }
        for (var t = 0; t < threads; t++)
            ws[t].setDaemon(true);
        for (var w : ws) w.start();
        Thread.sleep(warmupS * 1000L);

        long ops0 = sum(counters), t0 = System.nanoTime();
        long liveSum = 0, liveMax = 0, samples = 0;
        var end = t0 + measureS * 1_000_000_000L;
        while (System.nanoTime() < end) {
            Thread.sleep(100);
            var live = cache.liveNoMaintenance(sum(counters));
            liveSum += live;
            liveMax = Math.max(liveMax, live);
            samples++;
        }
        long ops1 = sum(counters), t1 = System.nanoTime();
        running.set(false);
        for (var w : ws) w.join();
        var inserted = sum(counters);
        // writers stopped: does anything clean up without calls?
        var idleStart = cache.liveNoMaintenance(inserted);
        Thread.sleep(idleS * 1000L);
        var idleEnd = cache.liveNoMaintenance(inserted);
        cache.close();

        var measured = (ops1 - ops0) / ((t1 - t0) / 1e9);    // ops/s
        double meanTtlS = 0;                                   // per-entry TTLs span [ttl, 2 ttl)
        if (perEntry) {
            for (var d : CacheAdapters.Ttl.of("perEntry", ttl).perEntry()) meanTtlS += d.toNanos() / 1e9;
            meanTtlS /= CacheAdapters.TTL_TABLE;
        } else {
            meanTtlS = ttlMs / 1000.0;
        }
        var ideal = measured * meanTtlS;
        return String.format(Locale.ROOT, "%-20s %12.2f %12d %12d %10.2f %12d %12d",
            variant, measured / 1e6, liveSum / Math.max(1, samples), liveMax, liveMax / ideal, idleStart, idleEnd);
    }

    private static long sum(Counter[] cs) {
        long s = 0;
        for (var c : cs) s += c.ops;
        return s;
    }
}
